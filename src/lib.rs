#![forbid(unsafe_code)]

pub mod config;
mod proof;
pub mod registry;
pub mod router;
pub mod security;
pub mod telemetry;

pub use config::GatewayConfig;
pub use router::{GatewayState, build_router};
