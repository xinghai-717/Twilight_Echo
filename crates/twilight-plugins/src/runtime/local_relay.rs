//! Loopback relay for provider downloads.
//!
//! The host download service only accepts a provider file delivered through a `127.0.0.1`
//! URL, while some provider CDNs (Kugou among them) serve plain HTTP that the sandbox refuses.
//! This module runs one tiny HTTP server per plugin-host process: a plugin asks for a relay URL,
//! and each request on that URL is streamed from the upstream CDN by the host client, so the
//! download service reads its bytes from loopback and the remote scheme never reaches the
//! sandbox policy path.

use crate::error::{PluginError, Result};
use crate::proxy::{ProxyAwareHttpClient, SafeFetchOptions};
use futures::StreamExt;
use std::collections::HashMap;
use std::sync::{Arc, OnceLock};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, OnceCell};

#[derive(Clone)]
struct RelayEntry {
    url: String,
    allowed_hosts: Arc<Vec<String>>,
    allow_loopback_http: bool,
    http: ProxyAwareHttpClient,
}

fn registry() -> &'static Arc<Mutex<HashMap<String, RelayEntry>>> {
    static REGISTRY: OnceLock<Arc<Mutex<HashMap<String, RelayEntry>>>> = OnceLock::new();
    REGISTRY.get_or_init(|| Arc::new(Mutex::new(HashMap::new())))
}

fn bound_port() -> &'static OnceCell<u16> {
    static PORT: OnceCell<u16> = OnceCell::const_new();
    &PORT
}

async fn ensure_server() -> Result<u16> {
    let port = bound_port()
        .get_or_try_init(|| async {
            let listener = TcpListener::bind(("127.0.0.1", 0))
                .await
                .map_err(|e| PluginError::Network(format!("cannot bind relay server: {e}")))?;
            let port = listener
                .local_addr()
                .map_err(|e| PluginError::Network(format!("relay server has no address: {e}")))?
                .port();
            tokio::spawn(async move {
                loop {
                    match listener.accept().await {
                        Ok((stream, _)) => {
                            tokio::spawn(async move {
                                let _ = serve_connection(stream).await;
                            });
                        }
                        Err(_) => break,
                    }
                }
            });
            Ok::<u16, PluginError>(port)
        })
        .await?;
    Ok(*port)
}

/// Registers `remote_url` for relay and returns the loopback URL the host may fetch.
pub async fn relay_url(
    http: ProxyAwareHttpClient,
    remote_url: &str,
    allowed_hosts: Arc<Vec<String>>,
    allow_loopback_http: bool,
) -> Result<String> {
    // Fail here rather than inside the download service: the caller gets the policy error.
    crate::proxy::validate_remote_url_with_hosts(remote_url, allow_loopback_http, allowed_hosts.as_slice())?;
    let port = ensure_server().await?;
    let token = uuid::Uuid::new_v4().simple().to_string();
    registry().lock().await.insert(
        token.clone(),
        RelayEntry {
            url: remote_url.to_string(),
            allowed_hosts,
            allow_loopback_http,
            http,
        },
    );
    // Relay URLs are handed to the host download queue and are single-use in practice; drop them
    // after a generous window so a retry still works but the table never grows without bound.
    let expire_token = token.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_secs(600)).await;
        registry().lock().await.remove(&expire_token);
    });
    Ok(format!("http://127.0.0.1:{port}/relay/{token}"))
}

fn content_type_for(url: &str) -> &'static str {
    let path = url.rsplit('/').next().unwrap_or_default().to_ascii_lowercase();
    if path.contains("flac") {
        "audio/flac"
    } else if path.contains("m4a") || path.contains("aac") {
        "audio/mp4"
    } else {
        "audio/mpeg"
    }
}

async fn serve_connection(mut stream: TcpStream) -> Result<()> {
    let mut head = Vec::new();
    let mut buf = [0u8; 1024];
    loop {
        let read = stream.read(&mut buf).await?;
        if read == 0 {
            return Ok(());
        }
        head.extend_from_slice(&buf[..read]);
        if head.windows(4).any(|w| w == b"\r\n\r\n") || head.len() > 8 * 1024 {
            break;
        }
    }
    let request = String::from_utf8_lossy(&head);
    let mut parts = request.lines().next().unwrap_or_default().split_whitespace();
    let method = parts.next().unwrap_or_default();
    let path = parts.next().unwrap_or_default();
    if method != "GET" && method != "HEAD" {
        let _ = stream
            .write_all(b"HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await;
        return Ok(());
    }
    let token = path.trim_start_matches("/relay/").trim_end_matches('/');
    let entry = {
        let map = registry().lock().await;
        map.get(token).cloned()
    };
    let Some(entry) = entry else {
        let _ = stream
            .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await;
        return Ok(());
    };

    let resp = entry
        .http
        .open_declared_stream(
            &entry.url,
            SafeFetchOptions {
                allow_loopback_http: entry.allow_loopback_http,
                max_bytes: usize::MAX,
                max_redirects: 5,
            },
            entry.allowed_hosts.as_slice(),
        )
        .await;
    let resp = match resp {
        Ok(resp) => resp,
        Err(error) => {
            let body = format!("relay failed: {error}");
            let head = format!(
                "HTTP/1.1 502 Bad Gateway\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = stream.write_all(head.as_bytes()).await;
            let _ = stream.write_all(body.as_bytes()).await;
            return Ok(());
        }
    };

    let content_type = content_type_for(&entry.url);
    match resp.content_length() {
        Some(len) => {
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {len}\r\nConnection: close\r\n\r\n"
            );
            stream.write_all(head.as_bytes()).await?;
        }
        None => {
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nConnection: close\r\n\r\n"
            );
            stream.write_all(head.as_bytes()).await?;
        }
    }
    if method == "HEAD" {
        return Ok(());
    }
    let mut body = resp.bytes_stream();
    while let Some(chunk) = body.next().await {
        match chunk {
            Ok(chunk) => {
                if stream.write_all(&chunk).await.is_err() {
                    // The host download service stopped reading (cancel or its own error).
                    return Ok(());
                }
            }
            Err(_) => return Ok(()),
        }
    }
    let _ = stream.shutdown().await;
    Ok(())
}
