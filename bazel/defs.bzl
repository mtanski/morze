"""Shared Bazel macros for Morze."""

load("@rules_rust//rust:defs.bzl", "rust_test")

def morze_integration_test(name, srcs, tags = [], **kwargs):
    """Declare an opt-in integration rust_test tagged manual + integration."""
    all_tags = ["integration", "manual"]
    for t in tags:
        if t not in all_tags:
            all_tags.append(t)
    rust_test(
        name = name,
        srcs = srcs,
        tags = all_tags,
        **kwargs
    )
