/*
 *     Copyright 2024 The Dragonfly Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

use bytes::Bytes;
use dragonfly_client_config::dfinit;
use dragonfly_client_core::{
    error::{ErrorType, OrErr},
    Error, Result,
};
use http_body_util::{BodyExt, Full};
use hyper::client::conn::http1::Builder as ClientBuilder;
use hyper_util::rt::TokioIo;
use serde_json::json;
use std::path::Path;
use tokio::net::UnixStream;
use tracing::{info, instrument};
use uuid::Uuid;

/// Bottlerocket represents the AWS Bottlerocket runtime manager.
/// Bottlerocket uses an API-based configuration model where settings
/// are modified via HTTP requests to a Unix domain socket.
#[derive(Debug, Clone)]
pub struct Bottlerocket {
    /// config is the configuration for initializing
    /// runtime environment for the dfdaemon.
    config: dfinit::Bottlerocket,

    /// proxy_config is the configuration for the dfdaemon's proxy server.
    proxy_config: dfinit::Proxy,
}

/// Bottlerocket implements the Bottlerocket runtime manager.
impl Bottlerocket {
    /// new creates a new Bottlerocket runtime manager.
    #[instrument(skip_all)]
    pub fn new(config: dfinit::Bottlerocket, proxy_config: dfinit::Proxy) -> Self {
        Self {
            config,
            proxy_config,
        }
    }

    /// run configures Bottlerocket container registry mirrors via the Bottlerocket API.
    /// It sends a PATCH request to update settings, then commits and applies the changes.
    #[instrument(skip_all)]
    pub async fn run(&self) -> Result<()> {
        let payload = self.build_mirrors_payload();
        let payload_str = serde_json::to_string(&payload).or_err(ErrorType::SerializeError)?;
        info!(
            "configuring Bottlerocket registry mirrors: {}",
            payload_str
        );

        let tx_id = format!("dfinit-{}", Uuid::new_v4());
        let socket_path = &self.config.api_socket_path;

        // PATCH /settings?tx={tx_id} to update container registry mirror settings.
        let patch_request = hyper::Request::builder()
            .method(hyper::Method::PATCH)
            .uri(format!("/settings?tx={}", tx_id))
            .header("Content-Type", "application/json")
            .body(Full::new(Bytes::from(payload_str)))
            .or_err(ErrorType::ConnectError)?;

        let (status, body) = Self::send_api_request(socket_path, patch_request).await?;
        if !status.is_success() {
            return Err(Error::Unknown(format!(
                "failed to PATCH Bottlerocket settings: status={}, body={}",
                status, body
            )));
        }
        info!("Bottlerocket settings updated successfully");

        // POST /tx/commit_and_apply?tx={tx_id} to commit and apply the settings.
        let commit_request = hyper::Request::builder()
            .method(hyper::Method::POST)
            .uri(format!("/tx/commit_and_apply?tx={}", tx_id))
            .body(Full::new(Bytes::new()))
            .or_err(ErrorType::ConnectError)?;

        let (status, body) = Self::send_api_request(socket_path, commit_request).await?;
        if !status.is_success() {
            return Err(Error::Unknown(format!(
                "failed to commit Bottlerocket settings: status={}, body={}",
                status, body
            )));
        }
        info!("Bottlerocket settings committed and applied successfully");

        Ok(())
    }

    /// build_mirrors_payload constructs the JSON payload for configuring
    /// container registry mirrors in Bottlerocket.
    fn build_mirrors_payload(&self) -> serde_json::Value {
        let mirrors: Vec<serde_json::Value> = self
            .config
            .registries
            .iter()
            .map(|r| {
                let endpoints = if r.endpoint.is_empty() {
                    vec![self.proxy_config.addr.clone()]
                } else {
                    r.endpoint.clone()
                };
                json!({
                    "registry": r.registry,
                    "endpoint": endpoints,
                })
            })
            .collect();

        json!({
            "container-registry": {
                "mirrors": mirrors
            }
        })
    }

    /// send_api_request sends an HTTP request to the Bottlerocket API
    /// via the Unix domain socket.
    async fn send_api_request(
        socket_path: &Path,
        request: hyper::Request<Full<Bytes>>,
    ) -> Result<(hyper::StatusCode, String)> {
        let stream = UnixStream::connect(socket_path).await?;
        let io = TokioIo::new(stream);
        let (mut client, conn) = ClientBuilder::new()
            .handshake(io)
            .await
            .or_err(ErrorType::ConnectError)?;

        tokio::task::spawn(async move {
            if let Err(err) = conn.await {
                tracing::error!("Bottlerocket API connection error: {:?}", err);
            }
        });

        let response = client
            .send_request(request)
            .await
            .or_err(ErrorType::ConnectError)?;

        let status = response.status();
        let body_bytes = response
            .into_body()
            .collect()
            .await
            .or_err(ErrorType::StreamError)?
            .to_bytes();
        let body = String::from_utf8_lossy(&body_bytes).to_string();

        Ok((status, body))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyper::StatusCode;
    use std::path::PathBuf;
    use tempfile::TempDir;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::UnixListener;

    #[test]
    fn test_build_mirrors_payload() {
        let bottlerocket = Bottlerocket::new(
            dfinit::Bottlerocket {
                api_socket_path: PathBuf::from("/run/api.sock"),
                registries: vec![
                    dfinit::BottlerocketRegistry {
                        registry: "docker.io".to_string(),
                        endpoint: vec!["http://127.0.0.1:65001".to_string()],
                    },
                    dfinit::BottlerocketRegistry {
                        registry: "ghcr.io".to_string(),
                        endpoint: vec![
                            "http://127.0.0.1:65001".to_string(),
                            "http://127.0.0.1:65002".to_string(),
                        ],
                    },
                ],
            },
            dfinit::Proxy {
                addr: "http://127.0.0.1:65001".to_string(),
            },
        );

        let payload = bottlerocket.build_mirrors_payload();
        let mirrors = payload["container-registry"]["mirrors"].as_array().unwrap();
        assert_eq!(mirrors.len(), 2);
        assert_eq!(mirrors[0]["registry"], "docker.io");
        assert_eq!(
            mirrors[0]["endpoint"].as_array().unwrap(),
            &vec![json!("http://127.0.0.1:65001")]
        );
        assert_eq!(mirrors[1]["registry"], "ghcr.io");
        assert_eq!(
            mirrors[1]["endpoint"].as_array().unwrap(),
            &vec![
                json!("http://127.0.0.1:65001"),
                json!("http://127.0.0.1:65002")
            ]
        );
    }

    #[test]
    fn test_build_mirrors_payload_default_endpoint() {
        let bottlerocket = Bottlerocket::new(
            dfinit::Bottlerocket {
                api_socket_path: PathBuf::from("/run/api.sock"),
                registries: vec![dfinit::BottlerocketRegistry {
                    registry: "docker.io".to_string(),
                    endpoint: vec![],
                }],
            },
            dfinit::Proxy {
                addr: "http://127.0.0.1:65001".to_string(),
            },
        );

        let payload = bottlerocket.build_mirrors_payload();
        let mirrors = payload["container-registry"]["mirrors"].as_array().unwrap();
        assert_eq!(mirrors.len(), 1);
        assert_eq!(mirrors[0]["registry"], "docker.io");
        assert_eq!(
            mirrors[0]["endpoint"].as_array().unwrap(),
            &vec![json!("http://127.0.0.1:65001")]
        );
    }

    /// Helper that starts a mock Bottlerocket API server on a Unix socket.
    /// Returns the socket path. The server expects a PATCH request followed
    /// by a POST commit request, responding with the given status codes.
    async fn start_mock_api_server(
        socket_path: &std::path::Path,
        patch_status: u16,
        commit_status: u16,
    ) -> tokio::task::JoinHandle<()> {
        let listener = UnixListener::bind(socket_path).unwrap();

        tokio::spawn(async move {
            // Handle PATCH /settings request.
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = vec![0u8; 4096];
                let n = stream.read(&mut buf).await.unwrap();
                let request = String::from_utf8_lossy(&buf[..n]);
                assert!(request.contains("PATCH /settings"));

                let response = format!(
                    "HTTP/1.1 {} OK\r\nContent-Length: 0\r\n\r\n",
                    patch_status
                );
                stream.write_all(response.as_bytes()).await.unwrap();
                stream.flush().await.unwrap();
            }

            // Handle POST /tx/commit_and_apply request.
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = vec![0u8; 4096];
                let n = stream.read(&mut buf).await.unwrap();
                let request = String::from_utf8_lossy(&buf[..n]);
                assert!(request.contains("POST /tx/commit_and_apply"));

                let response = format!(
                    "HTTP/1.1 {} OK\r\nContent-Length: 0\r\n\r\n",
                    commit_status
                );
                stream.write_all(response.as_bytes()).await.unwrap();
                stream.flush().await.unwrap();
            }
        })
    }

    #[tokio::test]
    async fn test_bottlerocket_run_success() {
        let temp_dir = TempDir::new().unwrap();
        let socket_path = temp_dir.path().join("api.sock");

        let server = start_mock_api_server(&socket_path, 204, 200).await;

        let bottlerocket = Bottlerocket::new(
            dfinit::Bottlerocket {
                api_socket_path: socket_path,
                registries: vec![dfinit::BottlerocketRegistry {
                    registry: "docker.io".to_string(),
                    endpoint: vec!["http://127.0.0.1:65001".to_string()],
                }],
            },
            dfinit::Proxy {
                addr: "http://127.0.0.1:65001".to_string(),
            },
        );

        let result = bottlerocket.run().await;
        assert!(result.is_ok(), "expected success, got: {:?}", result);

        server.abort();
    }

    #[tokio::test]
    async fn test_bottlerocket_run_socket_not_found() {
        let bottlerocket = Bottlerocket::new(
            dfinit::Bottlerocket {
                api_socket_path: PathBuf::from("/nonexistent/api.sock"),
                registries: vec![dfinit::BottlerocketRegistry {
                    registry: "docker.io".to_string(),
                    endpoint: vec![],
                }],
            },
            dfinit::Proxy {
                addr: "http://127.0.0.1:65001".to_string(),
            },
        );

        let result = bottlerocket.run().await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_bottlerocket_run_api_error() {
        let temp_dir = TempDir::new().unwrap();
        let socket_path = temp_dir.path().join("api.sock");

        let server = start_mock_api_server(&socket_path, 400, 200).await;

        let bottlerocket = Bottlerocket::new(
            dfinit::Bottlerocket {
                api_socket_path: socket_path,
                registries: vec![dfinit::BottlerocketRegistry {
                    registry: "docker.io".to_string(),
                    endpoint: vec![],
                }],
            },
            dfinit::Proxy {
                addr: "http://127.0.0.1:65001".to_string(),
            },
        );

        let result = bottlerocket.run().await;
        assert!(result.is_err());
        let err_msg = format!("{:?}", result.unwrap_err());
        assert!(err_msg.contains("failed to PATCH Bottlerocket settings"));

        server.abort();
    }

    #[tokio::test]
    async fn test_send_api_request() {
        let temp_dir = TempDir::new().unwrap();
        let socket_path = temp_dir.path().join("api.sock");

        let listener = UnixListener::bind(&socket_path).unwrap();
        let server = tokio::spawn(async move {
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = vec![0u8; 4096];
                let _ = stream.read(&mut buf).await.unwrap();

                let body = r#"{"status": "ok"}"#;
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{}",
                    body.len(),
                    body
                );
                stream.write_all(response.as_bytes()).await.unwrap();
                stream.flush().await.unwrap();
            }
        });

        let request = hyper::Request::builder()
            .method(hyper::Method::GET)
            .uri("/settings")
            .body(Full::new(Bytes::new()))
            .unwrap();

        let (status, body) = Bottlerocket::send_api_request(&socket_path, request)
            .await
            .unwrap();
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, r#"{"status": "ok"}"#);

        server.abort();
    }
}
