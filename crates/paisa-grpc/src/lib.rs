//! Generated gRPC types and the service that adapts them to `paisa-service`.
#![allow(clippy::result_large_err)] // tonic's generated handlers return tonic::Status; the signature is not ours to change.
pub mod paisa {
    tonic::include_proto!("paisa.v1");
}
pub mod service;
pub use service::GrpcPaisa;
