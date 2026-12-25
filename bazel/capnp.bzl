"""Hermetic Cap'n Proto Rust codegen macro for Bazel."""

load("@rules_rust//rust:defs.bzl", "rust_library")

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
            "@capnp-cpp//src/capnp:capnp_tool",
            "//bazel:capnpc_rust",
        ],
        cmd = (
            "OUTDIR=$$(mktemp -d) && " +
            "$(location @capnp-cpp//src/capnp:capnp_tool) compile " +
            prefix_arg + " " +
            "-o- " +
            "$(location %s) " % src +
            "| CAPNPC_OUT_DIR=$$OUTDIR $(location //bazel:capnpc_rust) && " +
            "cp $$OUTDIR/*.rs $@ && " +
            "rm -rf $$OUTDIR"
        ),
    )

def capnp_rust_library(name, src, crate_name = None, src_prefix = None):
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
        deps = ["@crates//:capnp"],
    )
