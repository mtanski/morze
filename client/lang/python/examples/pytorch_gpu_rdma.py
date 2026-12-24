"""Optional PyTorch GPUDirect RDMA state_dict checkpoint round-trip example."""

from __future__ import annotations

import argparse
import sys

from morze import FsClient, GpuFsClient, GpuRdmaMode, gpu_rdma_available, rdma_available
from morze.pytorch import load_state_dict, save_state_dict


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Save and load a PyTorch nn.Sequential MLP state_dict directly "
            "through Morze LFS over GPUDirect RDMA."
        )
    )
    parser.add_argument("--anchor", required=True, help="Path to cnode anchor file")
    parser.add_argument(
        "--rdma-dev",
        default=None,
        help="Optional RDMA device name (e.g. mlx5_0)",
    )
    parser.add_argument(
        "--mode",
        choices=("strict", "staging"),
        default="strict",
        help="GPUDirect RDMA registration mode",
    )
    parser.add_argument(
        "--checkpoint-dir",
        default="/gpu/mlp_ckpt",
        help="Destination checkpoint directory inside Morze LFS",
    )
    return parser.parse_args()


def _build_mlp(torch_mod: object, nn_mod: object) -> object:
    return nn_mod.Sequential(  # type: ignore[attr-defined]
        nn_mod.Linear(256, 512),  # type: ignore[attr-defined]
        nn_mod.ReLU(),  # type: ignore[attr-defined]
        nn_mod.Linear(512, 128),  # type: ignore[attr-defined]
    ).to(device="cuda", dtype=torch_mod.float32)  # type: ignore[attr-defined]


def main() -> int:
    args = parse_args()

    try:
        import torch
        from torch import nn
    except ImportError:
        print(
            "PyTorch is required for this example. Install with: "
            "pip install 'morze[pytorch]'",
            file=sys.stderr,
        )
        return 1

    if not torch.cuda.is_available():
        print("CUDA is not available in this PyTorch build/host.", file=sys.stderr)
        return 1

    mode = (
        GpuRdmaMode.STRICT
        if args.mode == "strict"
        else GpuRdmaMode.ALLOW_HOST_STAGING
    )
    print(
        f"rdma_available={rdma_available()} "
        f"gpu_rdma_available={gpu_rdma_available()} "
        f"mode={mode.name}"
    )

    src_model = _build_mlp(torch, nn)
    dst_model = _build_mlp(torch, nn)
    with torch.no_grad():
        for param in dst_model.parameters():  # type: ignore[attr-defined]
            param.zero_()

    src_state = src_model.state_dict()  # type: ignore[attr-defined]
    dst_state = dst_model.state_dict()  # type: ignore[attr-defined]
    stream = torch.cuda.current_stream()

    with (
        FsClient.open_anchor(args.anchor) as fs,
        GpuFsClient.open_anchor(
            args.anchor, rdma_dev=args.rdma_dev, mode=mode
        ) as gpu_fs,
    ):
        manifest = save_state_dict(
            fs, gpu_fs, args.checkpoint_dir, src_state, stream=stream
        )
        loaded_bytes = load_state_dict(
            fs, gpu_fs, args.checkpoint_dir, dst_state, stream=stream
        )
        torch.cuda.synchronize()

    for name, src_tensor in src_state.items():
        dst_tensor = dst_state[name]
        if not torch.equal(src_tensor, dst_tensor):
            raise AssertionError(
                f"parameter {name!r} did not match byte-for-byte after RDMA load"
            )

    print(
        f"OK: verified {len(manifest['tensors'])} tensors "
        f"({loaded_bytes} bytes) round-trip at {args.checkpoint_dir}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
