"""Shared Bazel macros for Morze."""

load("@rules_rust//rust:defs.bzl", "rust_test")

def morze_integration_test(name, srcs, tags = [], **kwargs):
    """Declare an integration rust_test tagged integration (plus manual for rdma/gpu)."""
    all_tags = ["integration"]
    for t in tags:
        if t not in all_tags:
            all_tags.append(t)
    if ("rdma" in all_tags or "gpu" in all_tags) and "manual" not in all_tags:
        all_tags.append("manual")
    rust_test(
        name = name,
        srcs = srcs,
        tags = all_tags,
        **kwargs
    )
