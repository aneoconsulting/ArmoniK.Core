// This file is part of the ArmoniK project. Copyright (C) ANEO, 2021-2026.
// SPDX-License-Identifier: AGPL-3.0-or-later

//! Accept loop: HTTP/1.1 and HTTP/2 (h2 over TLS through ALPN, h2c in clear),
//! optional TLS and mutual TLS, TCP keepalive and HTTP/2 PING frames.

use std::io::BufReader;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use hyper::service::Service as _;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::time::Instant;

use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder;
use hyper_util::service::TowerToHyperService;
use rustls::ServerConfig;
use rustls::server::WebPkiClientVerifier;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;

use crate::actor::Registry;
use crate::config::Config;

/// Longest a new connection may take to send the headers of its first request, TLS handshake
/// included: a peer that stays silent, or sends a few bytes and stops (the version sniff of the
/// auto builder and the HTTP/2 preface have no deadline of their own), would otherwise hold a
/// task and a file descriptor for good, TCP keepalive keeping it alive. A request under way at
/// the deadline, such as a long poll, is not cut. Later HTTP/1.1 requests get the 30 s header
/// timeout of hyper, HTTP/2 connections the PING keepalive.
const HANDSHAKE_TIMEOUT: Duration = if cfg!(test) {
    Duration::from_millis(200)
} else {
    Duration::from_secs(10)
};
/// Pause after a failed accept (out of file descriptors, typically), so that the loop does not
/// spin on the error.
const ACCEPT_ERROR_PAUSE: Duration = Duration::from_millis(100);

fn tls_config(cfg: &Config) -> anyhow::Result<Option<Arc<ServerConfig>>> {
    let (Some(cert), Some(key)) = (&cfg.tls_cert, &cfg.tls_key) else {
        return Ok(None);
    };
    let certs: Vec<CertificateDer> =
        CertificateDer::pem_reader_iter(&mut BufReader::new(std::fs::File::open(cert)?))
            .collect::<Result<_, _>>()?;
    let key = PrivateKeyDer::from_pem_reader(&mut BufReader::new(std::fs::File::open(key)?))?;
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()?;
    let builder = match &cfg.tls_client_ca {
        Some(ca) => {
            let mut roots = rustls::RootCertStore::empty();
            for c in CertificateDer::pem_reader_iter(&mut BufReader::new(std::fs::File::open(ca)?))
            {
                roots.add(c?)?;
            }
            let verifier =
                WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider).build()?;
            builder.with_client_cert_verifier(verifier)
        }
        None => builder.with_no_client_auth(),
    };
    let mut sc = builder.with_single_cert(certs, key)?;
    sc.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(Some(Arc::new(sc)))
}

/// Builder of the server runtime, as configured; the caller may refine it (thread names,
/// affinity) before building.
pub fn runtime_builder(cfg: &Config) -> tokio::runtime::Builder {
    let mut b = tokio::runtime::Builder::new_multi_thread();
    b.enable_all();
    if let Some(n) = cfg.worker_threads {
        b.worker_threads(usize::from(n));
    }
    b
}

/// Serves one connection, closed if the headers of no request have arrived by `deadline`.
async fn serve_io<I, S>(
    builder: Arc<Builder<TokioExecutor>>,
    io: I,
    app: S,
    peer: SocketAddr,
    deadline: Instant,
) where
    I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    S: tower::Service<
            hyper::Request<hyper::body::Incoming>,
            Response = axum::response::Response,
            Error = std::convert::Infallible,
        > + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
{
    let started = Arc::new(AtomicBool::new(false));
    let inner = TowerToHyperService::new(app);
    let flag = started.clone();
    let service = hyper::service::service_fn(move |req| {
        flag.store(true, Ordering::Relaxed);
        inner.call(req)
    });
    let conn = builder.serve_connection(TokioIo::new(io), service);
    tokio::pin!(conn);
    let result = tokio::select! {
        r = conn.as_mut() => r,
        _ = tokio::time::sleep_until(deadline) => {
            if !started.load(Ordering::Relaxed) {
                tracing::debug!(%peer, "no request within the handshake timeout, closed");
                return;
            }
            conn.await
        }
    };
    if let Err(e) = result {
        tracing::debug!(%peer, error = %e, "connection closed with error");
    }
}

/// Cleartext listener of `/v1/health` and `/metrics` only, for probes and scrapers that cannot
/// present the client certificate mutual TLS requires.
async fn serve_health(
    listener: TcpListener,
    reg: Arc<Registry>,
    builder: Arc<Builder<TokioExecutor>>,
) {
    let app = crate::http::health_app(reg);
    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(x) => x,
            Err(e) => {
                tracing::warn!(error = %e, "accept failed on the health listener");
                tokio::time::sleep(ACCEPT_ERROR_PAUSE).await;
                continue;
            }
        };
        let deadline = Instant::now() + HANDSHAKE_TIMEOUT;
        tokio::spawn(serve_io(
            builder.clone(),
            stream,
            app.clone(),
            peer,
            deadline,
        ));
    }
}

pub async fn serve(
    reg: Arc<Registry>,
    shutdown: impl std::future::Future<Output = ()>,
) -> anyhow::Result<()> {
    let cfg = reg.cfg.clone();
    let tls = tls_config(&cfg)?.map(TlsAcceptor::from);
    let listener = TcpListener::bind(cfg.listen).await?;
    tracing::info!(listen = %cfg.listen, tls = tls.is_some(), mtls = tls.is_some() && cfg.tls_client_ca.is_some(), epoch = reg.epoch, "broker listening");

    let app = crate::http::app(reg.clone());
    let ping = Duration::from_millis(cfg.ping_ms);
    let mut builder = Builder::new(TokioExecutor::new());
    builder
        .http2()
        .timer(TokioTimer::new())
        .keep_alive_interval(Some(ping))
        .keep_alive_timeout(ping);
    builder.http1().timer(TokioTimer::new());
    let builder = Arc::new(builder);

    if let Some(addr) = cfg.health_listen {
        let health = TcpListener::bind(addr).await?;
        tracing::info!(listen = %addr, "health listening");
        tokio::spawn(serve_health(health, reg.clone(), builder.clone()));
    }

    tokio::pin!(shutdown);
    loop {
        let (stream, peer) = tokio::select! {
            r = listener.accept() => match r {
                Ok(x) => x,
                Err(e) => {
                    tracing::warn!(error = %e, "accept failed");
                    tokio::time::sleep(ACCEPT_ERROR_PAUSE).await;
                    continue;
                }
            },
            _ = &mut shutdown => break,
        };
        let sock = socket2::SockRef::from(&stream);
        let _ = sock.set_tcp_keepalive(
            &socket2::TcpKeepalive::new()
                .with_time(ping)
                .with_interval(ping),
        );
        let _ = stream.set_nodelay(true);
        let app = app.clone();
        let builder = builder.clone();
        let tls = tls.clone();
        // One deadline for the TLS handshake and the first request together.
        let deadline = Instant::now() + HANDSHAKE_TIMEOUT;
        tokio::spawn(async move {
            match tls {
                Some(acceptor) => {
                    match tokio::time::timeout_at(deadline, acceptor.accept(stream)).await {
                        Ok(Ok(s)) => serve_io(builder, s, app, peer, deadline).await,
                        Ok(Err(e)) => tracing::debug!(%peer, error = %e, "TLS handshake failed"),
                        Err(_) => tracing::debug!(%peer, "TLS handshake timed out"),
                    }
                }
                None => serve_io(builder, stream, app, peer, deadline).await,
            }
        });
    }
    // Clean stop: sleepers get an empty answer, new requests get 503 shutting-down.
    reg.shutdown();
    tokio::time::sleep(Duration::from_secs(1)).await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use clap::Parser;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    use super::*;

    fn free_addr() -> String {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        format!("127.0.0.1:{port}")
    }

    async fn connect(addr: &str) -> TcpStream {
        loop {
            match TcpStream::connect(addr).await {
                Ok(c) => break c,
                Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
            }
        }
    }

    /// Sends one HTTP/1.1 request on a new connection and returns the whole answer.
    async fn request(addr: &str, method: &str, path: &str, body: &str) -> String {
        let mut client = connect(addr).await;
        client
            .write_all(
                format!(
                    "{method} {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\
                     Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        let mut answer = String::new();
        client.read_to_string(&mut answer).await.unwrap();
        answer
    }

    /// Starts a server, sends `prefix` and checks that the server closes the connection.
    async fn closes_after(prefix: &[u8]) {
        let listen = free_addr();
        let cfg = Config::parse_from(["armonik-broker", "--listen", &listen]);
        tokio::spawn(serve(Registry::new(cfg), std::future::pending()));
        let mut client = connect(&listen).await;
        client.write_all(prefix).await.unwrap();
        let mut buf = [0u8; 1];
        let read = tokio::time::timeout(HANDSHAKE_TIMEOUT * 3, client.read(&mut buf)).await;
        assert!(
            matches!(read, Ok(Ok(0)) | Ok(Err(_))),
            "the server should close a connection that sent {prefix:?} and stopped, got {read:?}"
        );
    }

    #[tokio::test]
    async fn a_silent_connection_is_closed() {
        closes_after(b"").await;
    }

    #[tokio::test]
    async fn a_partial_http2_preface_is_closed() {
        closes_after(b"P").await;
        closes_after(b"PRI * HTTP/2.0\r\n").await;
    }

    #[tokio::test]
    async fn a_partial_request_line_is_closed() {
        closes_after(b"GE").await;
    }

    #[tokio::test]
    async fn the_health_listener_serves_health_and_metrics_only() {
        let listen = free_addr();
        let health = free_addr();
        let cfg = Config::parse_from([
            "armonik-broker",
            "--listen",
            &listen,
            "--health-listen",
            &health,
        ]);
        tokio::spawn(serve(Registry::new(cfg), std::future::pending()));
        // No route of the queue, the direct pull and ack paths included: the listener is in
        // clear, without the client certificate mutual TLS asks for.
        for (method, path, status) in [
            ("GET", "/v1/health", "200"),
            ("GET", "/metrics", "200"),
            ("GET", "/v1/partitions/p/stats", "404"),
            ("POST", "/v1/partitions/p/pull", "404"),
            ("POST", "/v1/ack", "404"),
        ] {
            let answer = request(&health, method, path, "{}").await;
            assert!(
                answer.starts_with(&format!("HTTP/1.1 {status}")),
                "{method} {path}: {answer}"
            );
            assert!(
                answer.to_ascii_lowercase().contains("x-broker-epoch:"),
                "{method} {path}: {answer}"
            );
        }
    }

    #[tokio::test]
    async fn a_long_poll_outlives_the_handshake_timeout() {
        let listen = free_addr();
        let cfg = Config::parse_from(["armonik-broker", "--listen", &listen]);
        tokio::spawn(serve(Registry::new(cfg), std::future::pending()));
        let wait = HANDSHAKE_TIMEOUT * 5;
        let started = std::time::Instant::now();
        let answer = request(
            &listen,
            "POST",
            "/v1/partitions/p/pull",
            &format!("{{\"wait_ms\":{}}}", wait.as_millis()),
        )
        .await;
        assert!(answer.starts_with("HTTP/1.1 204"), "{answer}");
        assert!(started.elapsed() >= wait, "answered before its wait");
    }
}
