fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The sandbox has no protoc installed, so use the vendored binary. This keeps the build
    // reproducible on a machine with no protobuf toolchain.
    if std::env::var_os("PROTOC").is_none() {
        std::env::set_var("PROTOC", protoc_bin_vendored::protoc_bin_path()?);
    }
    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(&["../../proto/paisa.proto"], &["../../proto"])?;
    Ok(())
}
