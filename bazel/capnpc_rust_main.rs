fn main() {
    let out_dir = std::env::var("CAPNPC_OUT_DIR").unwrap_or_else(|_| ".".to_string());
    if let Err(e) = capnpc::codegen::CodeGenerationCommand::new()
        .output_directory(out_dir)
        .run(std::io::stdin())
    {
        eprintln!("capnpc-rust failed: {e}");
        std::process::exit(1);
    }
}
