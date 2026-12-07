#![forbid(unsafe_code)]

use std::path::PathBuf;
use tracing_subscriber::EnvFilter;

use a2a_gateway::{GatewayConfig, GatewayState, build_router};

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let config_path = std::env::args()
        .nth(1)
        .map(PathBuf::from)
        .or_else(|| std::env::var("A2A_GATEWAY_CONFIG").ok().map(PathBuf::from));

    let config = match config_path {
        Some(path) => GatewayConfig::from_toml_file(&path).unwrap_or_else(|err| {
            eprintln!("failed to load config {}: {err}", path.display());
            std::process::exit(1);
        }),
        None => GatewayConfig::default(),
    };

    let bind_addr = config.bind.clone();
    let state = GatewayState::new(config);
    state.registry.refresh_cards(&state.client).await;

    let app = build_router(state);
    let listener = tokio::net::TcpListener::bind(&bind_addr)
        .await
        .unwrap_or_else(|err| {
            eprintln!("failed to bind {bind_addr}: {err}");
            std::process::exit(1);
        });

    tracing::info!(addr = %bind_addr, "a2a-gateway listening");
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .expect("server error");
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
    tracing::info!("shutdown signal received");
}
