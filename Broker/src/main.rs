// This file is part of the ArmoniK project. Copyright (C) ANEO, 2021-2026.
// SPDX-License-Identifier: AGPL-3.0-or-later

//! ArmoniK Broker binary; the queue itself lives in the library (lib.rs).

use armonik_broker::{actor, config, server};

use clap::Parser;

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        if let Ok(mut s) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            s.recv().await;
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! { _ = ctrl_c => {}, _ = term => {} }
    tracing::info!("shutdown requested");
}

/// `armonik-broker health`: container health probe without extra tooling. It speaks cleartext
/// HTTP/1.1, so it targets `BROKER_HEALTH_LISTEN` when set, `BROKER_LISTEN` otherwise; with TLS
/// enabled and no health listener it cannot reach the server and says so.
fn health_probe() -> ! {
    use std::io::{Read, Write};
    let var = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty());
    let listen = match (var("BROKER_HEALTH_LISTEN"), var("BROKER_TLS_CERT")) {
        (Some(health), _) => health,
        (None, Some(_)) => {
            eprintln!(
                "armonik-broker health needs BROKER_HEALTH_LISTEN when TLS is enabled: it speaks cleartext"
            );
            std::process::exit(1)
        }
        (None, None) => var("BROKER_LISTEN").unwrap_or_else(|| "0.0.0.0:8080".into()),
    };
    let ok = listen
        .parse::<std::net::SocketAddr>()
        .map(|mut addr| {
            // A wildcard address is reached through the loopback of its family.
            if addr.ip().is_unspecified() {
                addr.set_ip(match addr {
                    std::net::SocketAddr::V4(_) => std::net::Ipv4Addr::LOCALHOST.into(),
                    std::net::SocketAddr::V6(_) => std::net::Ipv6Addr::LOCALHOST.into(),
                });
            }
            addr
        })
        .map_err(std::io::Error::other)
        .and_then(|addr| {
            let mut s =
                std::net::TcpStream::connect_timeout(&addr, std::time::Duration::from_secs(3))?;
            s.set_read_timeout(Some(std::time::Duration::from_secs(3)))?;
            s.write_all(
                b"GET /v1/health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
            )?;
            let mut buf = String::new();
            s.read_to_string(&mut buf)?;
            Ok(buf.starts_with("HTTP/1.1 200"))
        })
        .unwrap_or(false);
    std::process::exit(if ok { 0 } else { 1 })
}

fn main() -> anyhow::Result<()> {
    if std::env::args().nth(1).as_deref() == Some("health") {
        health_probe();
    }
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_env("BROKER_LOG")
                .unwrap_or_else(|_| "info".into()),
        )
        .init();
    let cfg = config::Config::parse();
    let rt = server::runtime_builder(&cfg).build()?;
    rt.block_on(async {
        let reg = actor::Registry::new(cfg);
        server::serve(reg, shutdown_signal()).await
    })
}
