"""Hermetic Cap'n Proto Rust codegen macro for Bazel."""

load("@bazel_skylib//rules:diff_test.bzl", "diff_test")
load("@rules_rust//rust:defs.bzl", "rust_library")

_CAPNP_TOOL = Label("@capnp-cpp//src/capnp:capnp_tool")
_CAPNPC_RUST = Label("//bazel:capnpc_rust")
_DEFAULT_CAPNP_DEP = Label("@crates//:capnp")

def capnp_rust_codegen(name, src, out, src_prefix = None):
    """Compile a .capnp schema into a Rust module using @capnp-cpp's capnp_tool."""
    if src_prefix:
        prefix_arg = "--src-prefix=$(RULEDIR)/%s" % src_prefix
    else:
        prefix_arg = "--src-prefix=$$(dirname $(location %s))" % src
    native.genrule(
        name = name,
        srcs = [src],
        outs = [out],
        tools = [
            _CAPNP_TOOL,
            _CAPNPC_RUST,
        ],
        cmd = (
            "OUTDIR=$$(mktemp -d) && " +
            "trap 'rm -rf $$OUTDIR' EXIT && " +
            "$(location %s) compile " % _CAPNP_TOOL +
            prefix_arg + " " +
            "-o- " +
            "$(location %s) " % src +
            "| CAPNPC_OUT_DIR=$$OUTDIR $(location %s) && " % _CAPNPC_RUST +
            "cp $$OUTDIR/*.rs $@"
        ),
    )

def capnp_rust_library(name, src, crate_name = None, src_prefix = None, checked_in = None, capnp_dep = None):
    """Compile a .capnp schema on demand into a Bazel rust_library target."""
    gen_name = name + "_gen"
    mod_name = crate_name or name
    out_file = mod_name + ".rs"
    capnp_rust_codegen(
        name = gen_name,
        src = src,
        out = out_file,
        src_prefix = src_prefix,
    )
    drift_target = checked_in
    if drift_target == None:
        matched = native.glob(["src/gen/" + out_file], allow_empty = True)
        if matched:
            drift_target = matched[0]
    if drift_target != None:
        diff_test(
            name = name + "_drift_test",
            file1 = ":" + gen_name,
            file2 = drift_target,
        )
    shim_name = name + "_shim"
    native.genrule(
        name = shim_name,
        srcs = [":" + gen_name],
        outs = [mod_name + "_lib.rs"],
        cmd = "printf 'pub mod %s { include!(\"%s\"); }\\npub use %s::*;\\n' > $@" % (mod_name, out_file, mod_name),
    )
    rust_library(
        name = name,
        crate_name = mod_name,
        srcs = [":" + gen_name, ":" + shim_name],
        crate_root = ":" + shim_name,
        edition = "2021",
        rustc_flags = [
            "-Adead_code",
            "-Aunused_parens",
            "-Aunused_imports",
        ],
        deps = [capnp_dep if capnp_dep != None else _DEFAULT_CAPNP_DEP],
    )
