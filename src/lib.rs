#![forbid(unsafe_code)]

pub mod api;
pub mod broker;
#[cfg(feature = "cluster")]
pub mod cluster;
pub mod config;
mod dashboard;
pub mod metrics;
pub mod model;
pub mod query;
mod read;
pub mod wal;

pub use api::{AppState, router};
pub use broker::Broker;
pub use config::ServerConfig;
