//! Connection fiber (`GenericFiber`) handling framed RPC I/O on a lane socket.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use morzedb_proto::{
    decode_request_envelope, encode_response, ErrorCode, RpcErrorPayload, RpcRequest, RpcResponse,
    MAX_FRAME_BYTES, PROTOCOL_VERSION,
};
use reactor::{GenericFiber, GenericFiberApi};

use crate::meta::ShardZero;

use super::{
    is_write_request, target_lane_for_request, CONN_PAYLOAD_SHRINK_THRESHOLD,
    CONN_PAYLOAD_SHRINK_TO,
};

pub(super) enum MdnodeConnOp {
    Recv {
        ptr: *mut u8,
        len: u32,
    },
    Send {
        ptr: *const u8,
        len: u32,
    },
    ExecLocal {
        req: RpcRequest,
        deadline_ms: u64,
        auth_token: Vec<u8>,
    },
    SteerRemote {
        target_lane: usize,
        req: RpcRequest,
        deadline_ms: u64,
        auth_token: Vec<u8>,
    },
    DrainCluster {
        req: RpcRequest,
        deadline_ms: u64,
        auth_token: Vec<u8>,
    },
    Close,
}

pub(super) enum MdnodeConnRes {
    Io(i32),
    Rpc(RpcResponse),
}

pub(super) type MdnodeConnFiber = GenericFiber<MdnodeConnOp, MdnodeConnRes, ()>;

pub(super) struct ConnCtx {
    pub(super) lane_idx: usize,
    pub(super) lane_count: usize,
    pub(super) node_id: u64,
    pub(super) owner_addr: String,
    pub(super) shard_zero: ShardZero,
    pub(super) draining: Arc<AtomicBool>,
    pub(super) stopping: Arc<AtomicBool>,
}

pub(super) fn err_resp(
    code: ErrorCode,
    message: String,
    shard_zero: &ShardZero,
    node_id: u64,
    owner_addr: &str,
) -> RpcResponse {
    RpcResponse::Error(RpcErrorPayload {
        code,
        message,
        latest_route_epoch: shard_zero.latest_route_epoch(),
        owner_node_id: node_id,
        owner_addr: owner_addr.to_string(),
    })
}

fn recv_exact_fiber(
    api: &mut GenericFiberApi<'_, MdnodeConnOp, MdnodeConnRes>,
    buf: &mut [u8],
) -> bool {
    let mut offset = 0usize;
    while offset < buf.len() {
        let len = (buf.len() - offset).min(u32::MAX as usize) as u32;
        let ptr = unsafe { buf.as_mut_ptr().add(offset) };
        match api.yield_op(MdnodeConnOp::Recv { ptr, len }) {
            MdnodeConnRes::Io(n) if n > 0 => {
                offset = offset.saturating_add((n as usize).min(buf.len() - offset));
            }
            _ => return false,
        }
    }
    true
}

fn send_all_fiber(
    api: &mut GenericFiberApi<'_, MdnodeConnOp, MdnodeConnRes>,
    mut data: &[u8],
) -> bool {
    while !data.is_empty() {
        let len = data.len().min(u32::MAX as usize) as u32;
        match api.yield_op(MdnodeConnOp::Send {
            ptr: data.as_ptr(),
            len,
        }) {
            MdnodeConnRes::Io(n) if n > 0 => {
                let sent = (n as usize).min(data.len());
                data = &data[sent..];
            }
            _ => return false,
        }
    }
    true
}

fn write_resp_fiber(
    api: &mut GenericFiberApi<'_, MdnodeConnOp, MdnodeConnRes>,
    resp: &RpcResponse,
    out: &mut Vec<u8>,
) -> bool {
    let bytes = match encode_response(resp) {
        Ok(b) => b,
        Err(_) => return false,
    };
    let len = match u32::try_from(bytes.len()) {
        Ok(l) => l,
        Err(_) => return false,
    };
    out.clear();
    out.reserve(4 + bytes.len());
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&bytes);
    send_all_fiber(api, out)
}

pub(super) fn spawn_mdnode_conn_fiber(ctx: Arc<ConnCtx>) -> MdnodeConnFiber {
    GenericFiber::spawn(move |api: &mut GenericFiberApi<'_, MdnodeConnOp, MdnodeConnRes>| {
        let mut len_buf = [0u8; 4];
        let mut payload = Vec::with_capacity(512);
        let mut write_buf = Vec::with_capacity(512);
        loop {
            if !recv_exact_fiber(api, &mut len_buf) {
                let _ = api.yield_op(MdnodeConnOp::Close);
                return;
            }
            let frame_len = u32::from_le_bytes(len_buf) as usize;
            if frame_len == 0 || frame_len > MAX_FRAME_BYTES {
                let resp = err_resp(
                    ErrorCode::InvalidArgument,
                    format!("invalid frame length: {frame_len}"),
                    &ctx.shard_zero,
                    ctx.node_id,
                    &ctx.owner_addr,
                );
                let _ = write_resp_fiber(api, &resp, &mut write_buf);
                let _ = api.yield_op(MdnodeConnOp::Close);
                return;
            }
            payload.clear();
            if payload.try_reserve_exact(frame_len).is_err() {
                let resp = err_resp(
                    ErrorCode::Overloaded,
                    format!("cannot allocate frame buffer of {frame_len} bytes"),
                    &ctx.shard_zero,
                    ctx.node_id,
                    &ctx.owner_addr,
                );
                let _ = write_resp_fiber(api, &resp, &mut write_buf);
                let _ = api.yield_op(MdnodeConnOp::Close);
                return;
            }
            payload.resize(frame_len, 0);
            if !recv_exact_fiber(api, &mut payload[..frame_len]) {
                let _ = api.yield_op(MdnodeConnOp::Close);
                return;
            }
            let resp = match decode_request_envelope(&payload[..frame_len]) {
                Ok(env) => {
                    if env.protocol_version != 0 && env.protocol_version != PROTOCOL_VERSION {
                        err_resp(
                            ErrorCode::InvalidArgument,
                            format!(
                                "unsupported protocol version {} (expected {})",
                                env.protocol_version, PROTOCOL_VERSION
                            ),
                            &ctx.shard_zero,
                            ctx.node_id,
                            &ctx.owner_addr,
                        )
                    } else if matches!(env.request, RpcRequest::Drain { .. }) {
                        match api.yield_op(MdnodeConnOp::DrainCluster {
                            req: env.request,
                            deadline_ms: env.deadline_ms,
                            auth_token: env.auth_token,
                        }) {
                            MdnodeConnRes::Rpc(r) => r,
                            _ => err_resp(
                                ErrorCode::IoError,
                                "unexpected drain result".to_string(),
                                &ctx.shard_zero,
                                ctx.node_id,
                                &ctx.owner_addr,
                            ),
                        }
                    } else if ctx.draining.load(Ordering::Acquire) && is_write_request(&env.request)
                    {
                        err_resp(
                            ErrorCode::Overloaded,
                            "server is draining".to_string(),
                            &ctx.shard_zero,
                            ctx.node_id,
                            &ctx.owner_addr,
                        )
                    } else {
                        let target_lane = target_lane_for_request(&env.request, ctx.lane_count);
                        let op = if target_lane == ctx.lane_idx {
                            MdnodeConnOp::ExecLocal {
                                req: env.request,
                                deadline_ms: env.deadline_ms,
                                auth_token: env.auth_token,
                            }
                        } else {
                            MdnodeConnOp::SteerRemote {
                                target_lane,
                                req: env.request,
                                deadline_ms: env.deadline_ms,
                                auth_token: env.auth_token,
                            }
                        };
                        match api.yield_op(op) {
                            MdnodeConnRes::Rpc(r) => r,
                            _ => err_resp(
                                ErrorCode::IoError,
                                "unexpected rpc result".to_string(),
                                &ctx.shard_zero,
                                ctx.node_id,
                                &ctx.owner_addr,
                            ),
                        }
                    }
                }
                Err(e) => err_resp(
                    ErrorCode::InvalidArgument,
                    format!("decode request failed: {e}"),
                    &ctx.shard_zero,
                    ctx.node_id,
                    &ctx.owner_addr,
                ),
            };
            if payload.capacity() > CONN_PAYLOAD_SHRINK_THRESHOLD {
                payload.clear();
                payload.shrink_to(CONN_PAYLOAD_SHRINK_TO);
            }
            if !write_resp_fiber(api, &resp, &mut write_buf) {
                let _ = api.yield_op(MdnodeConnOp::Close);
                return;
            }
        }
    })
}
