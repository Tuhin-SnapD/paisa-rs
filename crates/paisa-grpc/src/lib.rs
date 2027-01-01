//! Generated gRPC types and the service that adapts them to `paisa-service`.
pub mod paisa {
    tonic::include_proto!("paisa.v1");
}
pub mod service;
pub use service::GrpcPaisa;
