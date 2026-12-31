//! Core chunk RPC handlers (`put_chunk`, `get_chunk`, `list_chunks`).

use std::sync::Arc;

use shinkansen::reactor::trace;
use shinkansen::reactor::trace::{Ev, TraceRing};

use crate::wire_decode::{read_u128_le, read_u32_le, read_u64_le};
use crate::{
    cluster_caps, get_outcome, rid_of, FsBackend, PendingReply, Submit, TicketOutcome,
    CODE_BAD_REQUEST, CODE_FS_ERR, CODE_LIST_ERR, OP_GET_ADMIT, OP_LIST, OP_PUT_ADMIT, OP_PUT_DONE,
    OP_PUT_ERR,
};

pub(crate) struct DeferredPut<B: FsBackend + ?Sized> {
    pub(crate) fs: Arc<B>,
    pub(crate) trace: Option<Arc<TraceRing>>,
    pub(crate) fence: Arc<cluster_caps::LaneEpochFence>,
    pub(crate) seg_scratch: Vec<bytes::Bytes>,
}

impl<B: FsBackend + ?Sized> shinkansen::rpc::dispatch::RpcHandler for DeferredPut<B> {
    fn name(&self) -> &'static str {
        "put_chunk"
    }
    fn tag(&self) -> u8 {
        0x10
    }
    fn wants_segments(&self) -> bool {
        true
    }

    fn handle(
        &mut self,
        req: &shinkansen::rpc::dispatch::Request<'_>,
    ) -> shinkansen::rpc::dispatch::HandlerOutcome {
        use shinkansen::rpc::dispatch::{HandlerOutcome, Reply};
        if let Err(err) = self.fence.check_write(req.epoch) {
            return Reply::err_owned(cluster_caps::CODE_STALE_EPOCH, err.to_string()).into();
        }
        let (id, payload_len, res) = if let Some(segs) = req.segments {
            if segs.is_empty() || segs[0].len() < 16 {
                return Reply::err(CODE_BAD_REQUEST, "payload shorter than 16 bytes").into();
            }
            let mut id = [0u8; 16];
            id.copy_from_slice(&segs[0][..16]);
            let payload_len = segs.iter().map(|s| s.len()).sum::<usize>() - 16;
            self.seg_scratch.clear();
            self.seg_scratch.push(segs[0].slice(16..));
            self.seg_scratch.extend_from_slice(&segs[1..]);
            let r = self.fs.submit_put_segments(id, &self.seg_scratch);
            self.seg_scratch.clear();
            (id, payload_len, r)
        } else {
            let body = req.payload;
            if body.len() < 16 {
                return Reply::err(CODE_BAD_REQUEST, "payload shorter than 16 bytes").into();
            }
            let mut id = [0u8; 16];
            id.copy_from_slice(&body[..16]);
            (id, body.len() - 16, self.fs.submit_put(id, &body[16..]))
        };
        match res {
            Ok(Submit::Ticket(ticket)) => {
                if let Some(t) = &self.trace {
                    trace!(t, Ev::Op, rid_of(&id), OP_PUT_ADMIT, payload_len as u64);
                }
                let (pk, rid) = (req.peer_key, req.request_id);
                let trace = self.trace.clone();
                self.fs.register_completion(
                    ticket,
                    pk,
                    rid,
                    PendingReply::Put {
                        id,
                        payload_len,
                        trace,
                    },
                );
                HandlerOutcome::Pending
            }
            Ok(Submit::Refused(code)) => {
                if let Some(t) = &self.trace {
                    trace!(t, Ev::Op, rid_of(&id), OP_PUT_ERR, code as u64);
                }
                Reply::err_owned(code, "put refused: overloaded".to_string()).into()
            }
            Ok(Submit::Done(Ok(()))) => {
                if let Some(t) = &self.trace {
                    trace!(t, Ev::Op, rid_of(&id), OP_PUT_ADMIT, payload_len as u64);
                    trace!(t, Ev::Op, rid_of(&id), OP_PUT_DONE, payload_len as u64);
                }
                Reply::ok_bytes(bytes::Bytes::from_static(b"ok")).into()
            }
            Ok(Submit::Done(Err(e))) => {
                if let Some(t) = &self.trace {
                    trace!(t, Ev::Op, rid_of(&id), OP_PUT_ADMIT, payload_len as u64);
                    trace!(t, Ev::Op, rid_of(&id), OP_PUT_ERR, CODE_FS_ERR as u64);
                }
                Reply::err_owned(CODE_FS_ERR, format!("put failed: {e}")).into()
            }
            Err(e) => {
                if let Some(t) = &self.trace {
                    trace!(t, Ev::Op, rid_of(&id), OP_PUT_ERR, CODE_FS_ERR as u64);
                }
                Reply::err_owned(CODE_FS_ERR, format!("put failed: {e}")).into()
            }
        }
    }
}

pub(crate) struct ListChunks<B: FsBackend + ?Sized> {
    pub(crate) fs: Arc<B>,
    pub(crate) trace: Option<Arc<TraceRing>>,
}

impl<B: FsBackend + ?Sized> shinkansen::rpc::dispatch::RpcHandler for ListChunks<B> {
    fn name(&self) -> &'static str {
        "list_chunks"
    }
    fn tag(&self) -> u8 {
        0x12
    }
    fn handle(
        &mut self,
        req: &shinkansen::rpc::dispatch::Request<'_>,
    ) -> shinkansen::rpc::dispatch::HandlerOutcome {
        use shinkansen::rpc::dispatch::{HandlerOutcome, Reply};
        const LIST_PAGE_IDS: usize = 1024;
        let (cursor, limit) = if req.payload.is_empty() {
            (0u128, LIST_PAGE_IDS)
        } else if req.payload.len() == 20 {
            let (Some(cursor), Some(limit_u32)) =
                (read_u128_le(req.payload, 0), read_u32_le(req.payload, 16))
            else {
                return HandlerOutcome::Reply(Reply::err(
                    CODE_BAD_REQUEST,
                    "list_chunks expects empty payload or [cursor:16][limit:4]",
                ));
            };
            (cursor, (limit_u32 as usize).min(LIST_PAGE_IDS))
        } else {
            return HandlerOutcome::Reply(Reply::err(
                CODE_BAD_REQUEST,
                "list_chunks expects empty payload or [cursor:16][limit:4]",
            ));
        };
        match self.fs.list_page(cursor, limit) {
            Ok(ids) => {
                if let Some(t) = &self.trace {
                    trace!(t, Ev::Op, req.request_id, OP_LIST, ids.len() as u64);
                }
                let mut out = Vec::with_capacity(4 + ids.len() * 16);
                out.extend_from_slice(&(ids.len() as u32).to_le_bytes());
                for id in &ids {
                    out.extend_from_slice(id);
                }
                HandlerOutcome::Reply(Reply::ok(out))
            }
            Err(e) => {
                if let Some(t) = &self.trace {
                    trace!(t, Ev::Op, req.request_id, OP_LIST, CODE_LIST_ERR as u64);
                }
                HandlerOutcome::Reply(Reply::err_owned(
                    CODE_LIST_ERR,
                    format!("list failed: {e}"),
                ))
            }
        }
    }
}

pub(crate) struct DeferredGet<B: FsBackend + ?Sized> {
    pub(crate) fs: Arc<B>,
    pub(crate) trace: Option<Arc<TraceRing>>,
}

impl<B: FsBackend + ?Sized> shinkansen::rpc::dispatch::RpcHandler for DeferredGet<B> {
    fn name(&self) -> &'static str {
        "get_chunk"
    }
    fn tag(&self) -> u8 {
        0x11
    }
    fn handle(
        &mut self,
        req: &shinkansen::rpc::dispatch::Request<'_>,
    ) -> shinkansen::rpc::dispatch::HandlerOutcome {
        use shinkansen::rpc::dispatch::Reply;
        let (id, range) = if req.payload.len() == 16 {
            let mut id = [0u8; 16];
            id.copy_from_slice(req.payload);
            (id, None)
        } else if req.payload.len() == 28 {
            let mut id = [0u8; 16];
            id.copy_from_slice(&req.payload[0..16]);
            let (Some(offset), Some(len_u32)) =
                (read_u64_le(req.payload, 16), read_u32_le(req.payload, 24))
            else {
                return Reply::err(CODE_BAD_REQUEST, "payload must be 16 or 28 bytes").into();
            };
            (id, Some((offset, len_u32 as usize)))
        } else {
            return Reply::err(CODE_BAD_REQUEST, "payload must be 16 or 28 bytes").into();
        };
        if let Some(t) = &self.trace {
            trace!(t, Ev::Op, rid_of(&id), OP_GET_ADMIT, 0);
        }
        let trace = self.trace.clone();
        let res = match range {
            Some((offset, len)) => self.fs.submit_get_range(id, offset, len),
            None => self.fs.submit_get(id),
        };
        match res {
            Ok(Submit::Ticket(ticket)) => {
                let (pk, rid) = (req.peer_key, req.request_id);
                self.fs
                    .register_completion(ticket, pk, rid, PendingReply::Get { id, trace });
                shinkansen::rpc::dispatch::HandlerOutcome::Pending
            }
            Ok(Submit::Done(r)) => get_outcome(&self.trace, &id, TicketOutcome::Get(r)),
            Ok(Submit::Refused(code)) => shinkansen::rpc::dispatch::HandlerOutcome::Reply(
                Reply::err_owned(code, "get refused: overloaded".to_string()),
            ),
            Err(e) => get_outcome(&self.trace, &id, TicketOutcome::Get(Err(e))),
        }
    }
}

#[cfg(test)]
pub(crate) struct InstallEpoch {
    pub(crate) fence: Arc<cluster_caps::LaneEpochFence>,
}

#[cfg(test)]
impl shinkansen::rpc::dispatch::RpcHandler for InstallEpoch {
    fn name(&self) -> &'static str {
        "install_epoch"
    }
    fn tag(&self) -> u8 {
        0x13
    }

    fn handle(
        &mut self,
        req: &shinkansen::rpc::dispatch::Request<'_>,
    ) -> shinkansen::rpc::dispatch::HandlerOutcome {
        use shinkansen::rpc::dispatch::Reply;
        let bytes: [u8; 8] = match req.payload.try_into() {
            Ok(b) => b,
            Err(_) => {
                return Reply::err(CODE_BAD_REQUEST, "install_epoch expects 8-byte u64 LE").into()
            }
        };
        let new_epoch = u64::from_le_bytes(bytes);
        match self.fence.install(new_epoch) {
            Ok(installed) => Reply::ok(installed.to_le_bytes().to_vec()).into(),
            Err(err) => Reply::err_owned(cluster_caps::CODE_STALE_EPOCH, err.to_string()).into(),
        }
    }
}
