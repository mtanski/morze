use std::path::PathBuf;
use std::process::{Command, Stdio};

struct TempDirGuard(PathBuf);

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn morzedb_capnp_drift_test() {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let repo_root = manifest_dir
        .parent()
        .and_then(|p| p.parent())
        .expect("crates/proto lives two levels below repo root");
    let morze_dir = std::env::var_os("MORZE_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| repo_root.parent().expect("parent dir").join("morze"));

    let capnp_tool = std::env::var_os("CAPNP_TOOL")
        .map(PathBuf::from)
        .unwrap_or_else(|| morze_dir.join("bazel-bin/external/capnp-cpp+/src/capnp/capnp_tool"));
    let capnpc_rust = std::env::var_os("CAPNPC_RUST")
        .map(PathBuf::from)
        .unwrap_or_else(|| morze_dir.join("bazel-bin/bazel/capnpc_rust"));

    if !capnp_tool.exists() || !capnpc_rust.exists() {
        let msg = format!(
            "missing capnp drift tool(s) ({}, {})",
            capnp_tool.display(),
            capnpc_rust.display()
        );
        if std::env::var_os("CI").is_some() || std::env::var_os("REQUIRE_CAPNP_DRIFT").is_some() {
            panic!("morzedb_capnp_drift_test failed: {msg}");
        }
        eprintln!("skipping morzedb_capnp_drift_test: {msg}");
        return;
    }

    let proto_dir = repo_root.join("proto");
    let schema = proto_dir.join("morzedb_rpc.capnp");
    let checked_in = manifest_dir.join("src/gen/morzedb_rpc_capnp.rs");

    let tmp_dir = std::env::temp_dir().join(format!("morzedb_capnp_drift_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).expect("create temp dir");
    let _tmp_guard = TempDirGuard(tmp_dir.clone());

    let capnp_out = Command::new(&capnp_tool)
        .arg("compile")
        .arg(format!("--src-prefix={}", proto_dir.display()))
        .arg("-o-")
        .arg(&schema)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .expect("run capnp_tool");
    assert!(
        capnp_out.status.success(),
        "capnp_tool failed: {}",
        String::from_utf8_lossy(&capnp_out.stderr)
    );

    let mut child = Command::new(&capnpc_rust)
        .env("CAPNPC_OUT_DIR", &tmp_dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn capnpc_rust");
    {
        use std::io::Write;
        child
            .stdin
            .as_mut()
            .expect("stdin")
            .write_all(&capnp_out.stdout)
            .expect("write schema to capnpc_rust");
    }
    let rust_out = child.wait_with_output().expect("wait capnpc_rust");
    assert!(
        rust_out.status.success(),
        "capnpc_rust failed: {}",
        String::from_utf8_lossy(&rust_out.stderr)
    );

    let generated_path = tmp_dir.join("morzedb_rpc_capnp.rs");
    let generated = std::fs::read(&generated_path).expect("read generated rs");
    let checked_in_bytes = std::fs::read(&checked_in).expect("read checked-in rs");

    assert_eq!(
        generated, checked_in_bytes,
        "crates/proto/src/gen/morzedb_rpc_capnp.rs drifted from proto/morzedb_rpc.capnp; run scripts/gen-capnp.sh"
    );
}
