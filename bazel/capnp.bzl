"""Hermetic Cap'n Proto Rust codegen macro for Bazel."""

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
