// This file is part of the ArmoniK project. Copyright (C) ANEO, 2021-2026.
// SPDX-License-Identifier: AGPL-3.0-or-later

//! Accept loop: HTTP/1.1 and HTTP/2 (h2 over TLS through ALPN, h2c in clear),
//! optional TLS and mutual TLS, TCP keepalive and HTTP/2 PING frames.

use std::io::BufReader;
use std::sync::Arc;
use std::time::Duration;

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

/// Longest a new connection may take to start talking (TLS ClientHello, or the first bytes of
/// a cleartext request): a peer that stays silent would otherwise hold a task and a file
/// descriptor for good, TCP keepalive keeping it alive. HTTP/1.1 headers then get the 30 s
/// default of hyper.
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
        let service = TowerToHyperService::new(app.clone());
        let builder = builder.clone();
        let tls = tls.clone();
        tokio::spawn(async move {
            let result = match tls {
                Some(acceptor) => {
                    match tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(stream)).await {
                        Ok(Ok(s)) => builder.serve_connection(TokioIo::new(s), service).await,
                        Ok(Err(e)) => {
                            tracing::debug!(%peer, error = %e, "TLS handshake failed");
                            return;
                        }
                        Err(_) => {
                            tracing::debug!(%peer, "TLS handshake timed out");
                            return;
                        }
                    }
                }
                None => {
                    // The version sniff of the auto builder has no deadline of its own.
                    if tokio::time::timeout(HANDSHAKE_TIMEOUT, stream.readable())
                        .await
                        .is_err()
                    {
                        tracing::debug!(%peer, "connection silent, closed");
                        return;
                    }
                    builder
                        .serve_connection(TokioIo::new(stream), service)
                        .await
                }
            };
            if let Err(e) = result {
                tracing::debug!(%peer, error = %e, "connection closed with error");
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
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpStream;

    use super::*;

    #[tokio::test]
    async fn a_silent_connection_is_closed() {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let listen = format!("127.0.0.1:{port}");
        let cfg = Config::parse_from(["armonik-broker", "--listen", &listen]);
        tokio::spawn(serve(Registry::new(cfg), std::future::pending()));
        let mut client = loop {
            match TcpStream::connect(&listen).await {
                Ok(c) => break c,
                Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
            }
        };
        let mut buf = [0u8; 1];
        let read = tokio::time::timeout(HANDSHAKE_TIMEOUT * 2, client.read(&mut buf)).await;
        assert!(
            matches!(read, Ok(Ok(0)) | Ok(Err(_))),
            "the server should close a silent connection, got {read:?}"
        );
    }
}
