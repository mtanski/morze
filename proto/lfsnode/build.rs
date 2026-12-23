use std::path::{Path, PathBuf};

fn find_capnp_executable() -> PathBuf {
    if let Ok(path) = std::env::var("CAPNP") {
        if !path.is_empty() {
            return PathBuf::from(path);
        }
    }
    if let Ok(path_var) = std::env::var("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let candidate = dir.join("capnp");
            if candidate.is_file() {
                return candidate;
            }
        }
    }
    if let Ok(manifest_dir) = std::env::var("CARGO_MANIFEST_DIR") {
        let candidates = [
            "bazel-bin/external/capnp-cpp+/src/capnp/capnp_tool",
            "bazel-out/k8-fastbuild/bin/external/capnp-cpp+/src/capnp/capnp_tool",
        ];
        let mut dir = Path::new(&manifest_dir);
        loop {
            for rel in &candidates {
                let candidate = dir.join(rel);
                if candidate.is_file() {
                    return candidate;
                }
            }
            match dir.parent() {
                Some(parent) => dir = parent,
                None => break,
            }
        }
    }
    panic!(
        "capnp compiler not found: set CAPNP, install capnp on PATH, or build @capnp-cpp//src/capnp:capnp_tool via Bazel"
    );
}

fn main() {
    println!("cargo:rerun-if-env-changed=CAPNP");
    println!("cargo:rerun-if-changed=schema/lfs_disk.capnp");
    println!("cargo:rerun-if-changed=schema/lfs_rpc.capnp");
    let capnp = find_capnp_executable();
    capnpc::CompilerCommand::new()
        .capnp_executable(&capnp)
        .src_prefix("schema")
        .file("schema/lfs_disk.capnp")
        .file("schema/lfs_rpc.capnp")
        .run()
        .expect("capnpc failed for lfsnode schemas");
}
