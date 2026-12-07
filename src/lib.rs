#![forbid(unsafe_code)]

pub mod admission;
mod admission_kernel;
pub mod balancer;
pub mod cluster;
pub mod config;
pub mod control;
pub mod dial_guard;
pub mod fpps;
mod metrics;
pub mod runtime;
mod session;
mod state;
mod sv2;
pub mod target;
pub use sv2::keygen;
pub mod sv2_transport;

pub mod rpc {
    tonic::include_proto!("stratum.relay.v1");
}
