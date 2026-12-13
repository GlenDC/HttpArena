fn main() -> std::io::Result<()> {
    rama_grpc_build::protobuf::configure()
        .with_build_client(false)
        .compile_protos(&["benchmark.proto"], &["."])
}
