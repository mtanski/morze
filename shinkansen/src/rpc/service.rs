//! The RPC authoring layer (docs/network/rpc-layer.md): typed server
//! handlers and a typed client over the raw session. Adding one RPC
//! means writing one typed hook per side; the tag, codec and session
//! plumbing are fixed by this module.
//!
//! The `service!` macro (bottom) composes these pieces into a named
//! service with generated client methods; the pieces work standalone
//! too. Wrong direction is a runtime-typed error
//! (`ServiceClient::new`); unknown ops and malformed payloads are
//! typed errors; there is no byte-slice API on this layer.

use crate::client::{Direction, Session, SubmitError};
use crate::rpc::dispatch::{
    Event, HandlerOutcome, Reply, Request, RpcHandler, StatusCode, CODE_EMPTY_STREAM, STATUS_OK,
};
use crate::rpc::typed::{Decodable, Encodable};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// A service's own error type: the hook returns it, the wire code is
/// derived from the value, so "not found" is distinguishable from
/// "epoch fenced" without parsing English (rpc-layer.md section 3;
/// `String` implements this
/// with CODE_HANDLER,
/// so a service can start with `String` and grow a real error enum
/// without changing the call shape.
pub trait ServiceError: Send {
    /// The wire error code (0x0FF0 range is the layer's; a service
    /// picks its own values above that).
    fn code(&self) -> u16;
    /// The message that travels with the code.
    fn message(&self) -> String;
}

impl ServiceError for String {
    fn code(&self) -> u16 {
        CODE_HANDLER
    }
    fn message(&self) -> String {
        self.clone()
    }
}

/// A typed user hook for a small RPC: decoded request in, encoded
/// reply (or the service's typed error) out.
pub type SmallHook<Req, Rep, E> = Box<dyn FnMut(&Req) -> Result<Rep, E> + Send>;
/// A typed user hook for a streaming RPC: the whole reply set.
pub type StreamHook<Req, Rep, E> = Box<dyn FnMut(&Req) -> Result<Vec<Rep>, E> + Send>;

/// The typed layer's error codes. The session owns 0xFFFF
/// (CODE_UNKNOWN_OP); this layer owns the 0x0FF0 range.
pub const CODE_DECODE: u16 = StatusCode::Decode.as_u16();
pub const CODE_HANDLER: u16 = StatusCode::Handler.as_u16();

/// Why a typed client call failed. Every variant says which stage.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClientError {
    /// The session refused the submit (window full, too large, ...).
    Submit(SubmitError),
    /// The server answered with an error reply; code and message.
    Server { code: u16, message: String },
    /// The reply payload did not decode into the expected type.
    Decode,
    /// The deadline passed before a completion arrived.
    TimedOut,
}

/// The clock domain wire deadlines live in: UNIX-epoch
/// milliseconds (the reactor's `now`). Every `call*` method takes
/// `now_ms` explicitly for deterministic tests; production callers
/// pass `epoch_now()`. A mismatched (e.g. elapsed-since-start)
/// clock silently expires streamed replies server-side.
pub fn epoch_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// The typed client over a client-mode session. One outstanding call
/// at a time (rpc-layer.md section 5): the loop drives
/// `session.poll` until the completion, the timeout, or an error.
pub struct ServiceClient<'a, B: crate::bearer::Bearer> {
    session: &'a mut Session<B>,
}

impl<'a, B: crate::bearer::Bearer> ServiceClient<'a, B> {
    /// Wrap a client-mode session. A server session is a typed
    /// rejection (`Submit(WrongDirection)` on first use is too late;
    /// check up front).
    pub fn new(session: &'a mut Session<B>) -> Result<Self, SubmitError> {
        if session.direction() != Direction::Client {
            return Err(SubmitError::WrongDirection);
        }
        Ok(Self { session })
    }

    /// Submit a small RPC and drive the loop until it completes.
    ///
    /// `now_ms` is the session's clock: the same value goes into the
    /// submit (the wire deadline is `now_ms + deadline`) and into every
    /// poll, so the session's deadlines run on the clock the caller
    /// drives. When this loop's own `Instant` deadline passes first
    /// (the caller's clock and wall time disagree), the request is
    /// cancelled: the in-flight entry and its credit are released
/// here, so a timeout never wedges the session
/// `call` is the hardened path.
    pub fn call<Req: Encodable, Rep: Decodable>(
        &mut self,
        tag: u8,
        tenant: u64,
        epoch: u64,
        req: &Req,
        deadline: Duration,
        now_ms: u64,
    ) -> Result<Rep, ClientError> {
        let mut payload = Vec::with_capacity(req.encoded_len());
        req.encode(&mut payload);
        let request_id = self
            .session
            .submit_small(
                tag,
                tenant,
                epoch,
                &payload,
                deadline.as_millis() as u64,
                now_ms,
                false,
            )
            .map_err(ClientError::Submit)?;

        let started = Instant::now();
        let mut events_buf: Vec<Event> = Vec::new();
        let mut streamed_body: Option<Vec<u8>> = None;
        loop {
            self.session.poll_into(now_ms, &mut events_buf);
            for event in events_buf.drain(..) {
                match event {
                    Event::Completed { request_id: id, reply } if id == request_id => {
                        return match reply {
                            Reply::Ok { body } => {
                                let (value, _) = Rep::decode(&body).ok_or(ClientError::Decode)?;
                                Ok(value)
                            }
                            other => match other.status() {
                                STATUS_OK => Err(ClientError::Decode),
                                _ => Err(ClientError::Server {
                                    code: other.code(),
                                    message: String::from_utf8_lossy(&other.body()).into_owned(),
                                }),
                            },
                        };
                    }
                    Event::StreamChunk { request_id: id, reply, .. } if id == request_id => {
                        match reply {
                            Reply::Ok { body } | Reply::Chunk { body } => {
                                streamed_body
                                    .get_or_insert_with(Vec::new)
                                    .extend_from_slice(&body);
                            }
                            Reply::Err { code, message } | Reply::ChunkErr { code, message } => {
                                return Err(ClientError::Server { code, message });
                            }
                        }
                    }
                    Event::StreamCompleted { request_id: id, .. } if id == request_id => {
                        let body = streamed_body.unwrap_or_default();
                        let (value, _) = Rep::decode(&body).ok_or(ClientError::Decode)?;
                        return Ok(value);
                    }
                    Event::TimedOut { request_id: id } if id == request_id => {
                        return Err(ClientError::TimedOut);
                    }
                    _ => {}
                }
            }
            if started.elapsed() >= deadline {
                // The loop's clock gave up. Cancel so the entry and
                // its credit do not leak (the session's clock may
                // never reach the wire deadline on its own).
                self.session.cancel(request_id);
                return Err(ClientError::TimedOut);
            }
            std::thread::yield_now();
        }
    }

    /// Submit a streaming RPC and buffer every chunk. The LAST chunk
    /// ends the call; a server error mid-stream surfaces as
    /// `ClientError::Server` after the chunks that made it stand.
    /// Clock rules as `call`.
    pub fn call_stream<Req: Encodable, Rep: Decodable>(
        &mut self,
        tag: u8,
        tenant: u64,
        epoch: u64,
        req: &Req,
        deadline: Duration,
        now_ms: u64,
    ) -> Result<Vec<Rep>, ClientError> {
        let mut payload = Vec::with_capacity(req.encoded_len());
        req.encode(&mut payload);
        let request_id = self
            .session
            .submit_stream(
                tag,
                tenant,
                epoch,
                &payload,
                deadline.as_millis() as u64,
                now_ms,
            )
            .map_err(ClientError::Submit)?;

        let started = Instant::now();
        let mut out = Vec::new();
        let mut events_buf: Vec<Event> = Vec::new();
        loop {
            self.session.poll_into(now_ms, &mut events_buf);
            for event in events_buf.drain(..) {
                match event {
                    Event::StreamChunk { request_id: id, reply, .. } if id == request_id => {
                        match reply {
                            Reply::Ok { body } | Reply::Chunk { body } => {
                                let (value, _) = match Rep::decode(&body) {
                                    Some(v) => v,
                                    None => {
                                        self.session.cancel(request_id);
                                        return Err(ClientError::Decode);
                                    }
                                };
                                out.push(value);
                            }
                            // A mid-stream error is the final message;
                            // the chunks already collected stand.
                            Reply::Err { code, message } | Reply::ChunkErr { code, message } => {
                                return Err(ClientError::Server { code, message });
                            }
                        }
                    }
                    // StreamCompleted replays every chunk already
                    // surfaced as StreamChunk (dispatch.rs); it is the
                    // terminator, not extra data.
                    Event::StreamCompleted { request_id: id, .. } if id == request_id => {
                        return Ok(out);
                    }
                    Event::TimedOut { request_id: id } if id == request_id => {
                        return Err(ClientError::TimedOut);
                    }
                    _ => {}
                }
            }
            if started.elapsed() >= deadline {
                self.session.cancel(request_id);
                return Err(ClientError::TimedOut);
            }
            std::thread::yield_now();
        }
    }

    /// One-shot block call: raw payload bytes in, concatenated
    /// reply-unit bodies out. The transparent large-block primitive
    /// over the streaming machinery: `submit_stream` fragments
    /// payloads that exceed one datagram client-side (server
    /// reassembles), and reply units stream back concatenated
    /// here -- one call carries a full block (up to the 1 MiB unit
    /// bound) with no app-level chunking. Clock rules as `call`.
    pub fn call_block(
        &mut self,
        tag: u8,
        tenant: u64,
        epoch: u64,
        payload: &[u8],
        deadline: Duration,
        now_ms: u64,
    ) -> Result<Vec<u8>, ClientError> {
        let request_id = self
            .session
            .submit_stream(
                tag,
                tenant,
                epoch,
                payload,
                deadline.as_millis() as u64,
                now_ms,
            )
            .map_err(ClientError::Submit)?;

        let started = Instant::now();
        let mut out: Vec<u8> = Vec::new();
        let mut events_buf: Vec<Event> = Vec::new();
        loop {
            self.session.poll_into(now_ms, &mut events_buf);
            for event in events_buf.drain(..) {
                match event {
                    Event::StreamChunk { request_id: id, reply, .. } if id == request_id => {
                        match reply {
                            Reply::Ok { body } | Reply::Chunk { body } => {
                                out.extend_from_slice(&body)
                            }
                            Reply::Err { code, message } | Reply::ChunkErr { code, message } => {
                                return Err(ClientError::Server { code, message });
                            }
                        }
                    }
                    // StreamCompleted replays every chunk already
                    // surfaced as StreamChunk; terminator, not data.
                    Event::StreamCompleted { request_id: id, .. } if id == request_id => {
                        return Ok(out);
                    }
                    // A single-datagram reply to a streamed submit
                    // (the server answered small): its body is the
                    // whole result.
                    Event::Completed { request_id: id, reply } if id == request_id => {
                        return match reply {
                            Reply::Ok { body } => Ok(body.to_vec()),
                            other => Err(ClientError::Server {
                                code: other.code(),
                                message: String::from_utf8_lossy(&other.body()).into_owned(),
                            }),
                        };
                    }
                    Event::TimedOut { request_id: id } if id == request_id => {
                        return Err(ClientError::TimedOut);
                    }
                    _ => {}
                }
            }
            if started.elapsed() >= deadline {
                self.session.cancel(request_id);
                return Err(ClientError::TimedOut);
            }
            std::thread::yield_now();
        }
    }

    /// Submit a streaming RPC and deliver each message as it arrives,
    /// in stream order, through `on_chunk`. The value is handed over
    /// by value; the consumer accumulates in its own closure -- this
    /// method returns unit on success (use `call_stream` for a
    /// buffered `Vec`). Use this when the reply set does not fit
    /// memory or the consumer wants messages before the stream ends
    /// (rpc-layer.md section 6, the per-chunk surface on the typed
    /// layer).
    ///
    /// The callback returns `StreamNext`: `Continue` keeps the stream
    /// running, `Stop` cancels the request -- the consumer keeps what
    /// it collected and gets `Ok(())` (the consumer is done early; a
    /// late reply is dropped like any late reply). A server error
    /// mid-stream is the final message: everything delivered before
    /// it stands, then `Err(ClientError::Server)`. Clock rules as
    /// `call`.
    #[allow(clippy::too_many_arguments)]
    pub fn call_stream_with<Req: Encodable, Rep: Decodable>(
        &mut self,
        tag: u8,
        tenant: u64,
        epoch: u64,
        req: &Req,
        deadline: Duration,
        now_ms: u64,
        mut on_chunk: impl FnMut(Rep, StreamChunkMeta) -> StreamNext,
    ) -> Result<(), ClientError> {
        let mut payload = Vec::with_capacity(req.encoded_len());
        req.encode(&mut payload);
        let request_id = self
            .session
            .submit_stream(
                tag,
                tenant,
                epoch,
                &payload,
                deadline.as_millis() as u64,
                now_ms,
            )
            .map_err(ClientError::Submit)?;

        let started = Instant::now();
        let mut delivered = 0usize;
        let mut events_buf: Vec<Event> = Vec::new();
        loop {
            self.session.poll_into(now_ms, &mut events_buf);
            for event in events_buf.drain(..) {
                match event {
                    Event::StreamChunk { request_id: id, message_seq, reply } if id == request_id => {
                        match reply {
                            Reply::Ok { body } | Reply::Chunk { body } => {
                                let (value, _) = match Rep::decode(&body) {
                                    Some(v) => v,
                                    None => {
                                        self.session.cancel(request_id);
                                        return Err(ClientError::Decode);
                                    }
                                };
                                let meta = StreamChunkMeta {
                                    message_seq,
                                    delivered,
                                };
                                delivered += 1;
                                match on_chunk(value, meta) {
                                    StreamNext::Continue => {}
                                    StreamNext::Stop => {
                                        // The consumer is done: cancel
                                        // releases the entry and the
                                        // credit; late messages are
                                        // dropped like any late reply.
                                        self.session.cancel(request_id);
                                        return Ok(());
                                    }
                                }
                            }
                            // A mid-stream error is the final message;
                            // the chunks already delivered stand.
                            Reply::Err { code, message } | Reply::ChunkErr { code, message } => {
                                return Err(ClientError::Server { code, message });
                            }
                        }
                    }
                    // StreamCompleted replays every chunk already
                    // surfaced as StreamChunk (dispatch.rs); it is the
                    // terminator, not extra data.
                    Event::StreamCompleted { request_id: id, .. } if id == request_id => {
                        return Ok(());
                    }
                    Event::TimedOut { request_id: id } if id == request_id => {
                        return Err(ClientError::TimedOut);
                    }
                    _ => {}
                }
            }
            if started.elapsed() >= deadline {
                self.session.cancel(request_id);
                return Err(ClientError::TimedOut);
            }
            std::thread::yield_now();
        }
    }
}

/// Whether an incremental streaming consumer wants the next message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamNext {
    /// Keep the stream running.
    Continue,
    /// The consumer has what it needs: cancel the request; the
    /// messages delivered so far are the result.
    Stop,
}

/// The delivery metadata of one streamed message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamChunkMeta {
    /// The message's 1-based position in the stream.
    pub message_seq: u32,
    /// How many messages were delivered before this one.
    pub delivered: usize,
}

/// One typed small-RPC handler: decodes the payload, runs the user
/// hook, encodes the reply. A malformed payload is answered with
/// CODE_DECODE and the hook is never called on garbage. The hook's
/// error value decides the wire code via `ServiceError`.
pub struct TypedHandler<Req, Rep, E> {
    tag: u8,
    hook: SmallHook<Req, Rep, E>,
    _marker: std::marker::PhantomData<fn(Req)>,
}

impl<Req: Decodable + 'static, Rep: Encodable + 'static, E: ServiceError + 'static>
    TypedHandler<Req, Rep, E>
{
    pub fn new(tag: u8, hook: SmallHook<Req, Rep, E>) -> Self {
        Self {
            tag,
            hook,
            _marker: std::marker::PhantomData,
        }
    }
}

impl<Req: Decodable + 'static, Rep: Encodable + 'static, E: ServiceError + 'static> RpcHandler
    for TypedHandler<Req, Rep, E>
{
    fn name(&self) -> &'static str {
        "typed-rpc"
    }
    fn tag(&self) -> u8 {
        self.tag
    }
    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        let Some((decoded, _)) = Req::decode(req.payload) else {
            return HandlerOutcome::Reply(Reply::err(CODE_DECODE, "malformed request payload"));
        };
        match (self.hook)(&decoded) {
            Ok(rep) => {
                let mut body = Vec::with_capacity(rep.encoded_len());
                rep.encode(&mut body);
                HandlerOutcome::Reply(Reply::ok(body))
            }
            Err(e) => HandlerOutcome::Reply(Reply::err_owned(e.code(), e.message())),
        }
    }
}

/// One typed streaming-RPC handler: decodes, runs the hook (which
/// returns the whole reply set), hands it to the session outbox.
pub struct TypedStreamHandler<Req, Rep, E> {
    tag: u8,
    hook: StreamHook<Req, Rep, E>,
    _marker: std::marker::PhantomData<fn(Req)>,
}

impl<Req: Decodable + 'static, Rep: Encodable + 'static, E: ServiceError + 'static>
    TypedStreamHandler<Req, Rep, E>
{
    pub fn new(tag: u8, hook: StreamHook<Req, Rep, E>) -> Self {
        Self {
            tag,
            hook,
            _marker: std::marker::PhantomData,
        }
    }
}

impl<Req: Decodable + 'static, Rep: Encodable + 'static, E: ServiceError + 'static> RpcHandler
    for TypedStreamHandler<Req, Rep, E>
{
    fn name(&self) -> &'static str {
        "typed-stream"
    }
    fn tag(&self) -> u8 {
        self.tag
    }
    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        let Some((decoded, _)) = Req::decode(req.payload) else {
            return HandlerOutcome::Reply(Reply::err(CODE_DECODE, "malformed request payload"));
        };
        match (self.hook)(&decoded) {
            Ok(reps) if reps.is_empty() => {
                HandlerOutcome::Reply(Reply::err(CODE_EMPTY_STREAM, "empty stream"))
            }
            Ok(reps) => HandlerOutcome::Stream(
                reps.into_iter().map(|rep| {
                    let mut body = Vec::with_capacity(rep.encoded_len());
                    rep.encode(&mut body);
                    Reply::chunk(body)
                }).collect(),
            ),
            Err(e) => HandlerOutcome::Reply(Reply::err_owned(e.code(), e.message())),
        }
    }
}

/// Declare a service in the shape rpc-layer.md section 1 describes:
/// a module with one entry per RPC, each naming its tag, request and
/// reply types and error type; a `Server` handle registering every
/// handler in one call; and a `Client` with one method per RPC, the
/// request/reply types baked in (a wrong type at the call site is a
/// compile error, not a runtime decode surprise).
///
/// ```ignore
/// mod store {
///     shinkansen::service! {
///         service Store {
///             rpc get(tag = 0x10, error StoreError) -> (GetReq, GetReply);
///             // `as list_each` names the incremental-delivery
///             // method; the buffered method is `list`.
///             stream list as list_each(tag = 0x11, error StoreError) -> (ListReq, ListReply);
///         }
///     }
/// }
/// // Server is a unit struct; each method registers one handler and
/// // chains. add_to() ends the registration.
/// // server: store::Server.get(&mut session, get_hook)
/// //                  .list(&mut session, list_hook)
/// //                  .add_to(&mut session);
/// // client buffered:  client.list(tenant, epoch, &req, deadline, now_ms) -> Vec<ListReply>
/// // client incremental: client.list_each(tenant, epoch, &req, deadline, now_ms,
/// //     |reply, meta| { ...; StreamNext::Continue or StreamNext::Stop })
/// ```
///
/// Duplicate tags inside one declaration are a compile error (the
/// generated `const` block asserts the tags pairwise distinct at
/// compile time). Two services reusing a tag, or `add_to` called on a
/// client-mode session, stay runtime checks of the session layer --
/// the doc's claim was narrowed accordingly
/// The handler is the caller.
#[macro_export]
macro_rules! service {
    (
        service $svc:ident {
            $( rpc $name:ident (tag = $tag:expr , error $err:ty) -> ($req:ty , $rep:ty) ; )*
            $(
                stream $sname:ident as $sdeliver:ident
                (tag = $stag:expr , error $serr:ty) -> ($sreq:ty , $srep:ty) ;
            )*
        }
    ) => {
        #[allow(unused_imports)]
        pub mod $svc {
            use $crate::rpc::service::ServiceError;

            /// Compile-time tag-collision check: an `assert!` in a
            /// const context fails the build, not a run.
            const TAGS_ARE_DISTINCT: () = {
                let tags = [$( $tag ),* , $( $stag ),*];
                let mut i = 0;
                while i < tags.len() {
                    let mut j = i + 1;
                    while j < tags.len() {
                        assert!(tags[i] != tags[j], "two RPCs share an op tag");
                        j += 1;
                    }
                    i += 1;
                }
            };
            #[allow(path_statements)]
            const _TAG_CHECK: () = TAGS_ARE_DISTINCT;

            /// The server handle: register every RPC's handler in one
            /// call, in declaration order.
            pub struct Server;

            impl Server {
                $(
                    /// Set the hook for the `$name` RPC (tag $tag).
                    #[allow(clippy::let_unit_value)]
                    pub fn $name<B, F>(self, session: &mut $crate::client::session::Session<B>, hook: F) -> Self
                    where
                        B: $crate::bearer::Bearer,
                        F: FnMut(&$req) -> ::std::result::Result<$rep, $err> + Send + 'static,
                    {
                        let mut hook = hook;
                        $crate::client::Session::add_handler(
                            session,
                            Box::new($crate::rpc::service::TypedHandler::<$req, $rep, $err>::new(
                                $tag,
                                Box::new(move |req: &$req| hook(req)),
                            )),
                        );
                        self
                    }
                )*
                $(
                    /// Set the hook for the `$sname` stream (tag $stag).
                    #[allow(clippy::let_unit_value)]
                    pub fn $sname<B, F>(self, session: &mut $crate::client::session::Session<B>, hook: F) -> Self
                    where
                        B: $crate::bearer::Bearer,
                        F: FnMut(&$sreq) -> ::std::result::Result<::std::vec::Vec<$srep>, $serr> + Send + 'static,
                    {
                        let mut hook = hook;
                        $crate::client::Session::add_handler(
                            session,
                            Box::new($crate::rpc::service::TypedStreamHandler::<$sreq, $srep, $serr>::new(
                                $stag,
                                Box::new(move |req: &$sreq| hook(req)),
                            )),
                        );
                        self
                    }
                )*

                /// Close the registration on the session. The
                /// per-RPC methods already registered each handler
                /// as it ran; this exists so a fully-declared service
                /// reads as one statement end to end.
                pub fn add_to<B: $crate::bearer::Bearer>(self, _session: &mut $crate::client::session::Session<B>) -> Self {
                    self
                }
            }

            /// The typed client: one method per RPC, request and reply
            /// types baked in. `now_ms` is the session's clock (see
            /// `ServiceClient::call`).
            pub struct Client<'a, B: $crate::bearer::Bearer> {
                inner: $crate::rpc::service::ServiceClient<'a, B>,
            }

            impl<'a, B: $crate::bearer::Bearer> Client<'a, B> {
                pub fn new(
                    session: &'a mut $crate::client::session::Session<B>,
                ) -> ::std::result::Result<Self, $crate::client::SubmitError> {
                    Ok(Self {
                        inner: $crate::rpc::service::ServiceClient::new(session)?,
                    })
                }

                $(
                    /// The `$name` RPC (tag $tag). F = the hook's error
                    /// type; the wire code of a server error comes
                    /// from `ServiceError`.
                    pub fn $name(
                        &mut self,
                        tenant: u64,
                        epoch: u64,
                        req: &$req,
                        deadline: ::std::time::Duration,
                        now_ms: u64,
                    ) -> ::std::result::Result<$rep, $crate::rpc::service::ClientError> {
                        self.inner.call($tag, tenant, epoch, req, deadline, now_ms)
                    }
                )*
                $(
                    /// The `$sname` streaming RPC (tag $stag), buffered:
                    /// every message is collected and returned as a
                    /// `Vec` when the stream completes.
                    pub fn $sname(
                        &mut self,
                        tenant: u64,
                        epoch: u64,
                        req: &$sreq,
                        deadline: ::std::time::Duration,
                        now_ms: u64,
                    ) -> ::std::result::Result<::std::vec::Vec<$srep>, $crate::rpc::service::ClientError> {
                        self.inner.call_stream($stag, tenant, epoch, req, deadline, now_ms)
                    }
                )*
                $(
                    /// The incremental form of `$sname` (tag $stag):
                    /// each message is delivered through the callback
                    /// as it arrives, in stream order; the callback
                    /// returns `StreamNext::Stop` to cancel the rest
                    /// and keep what was delivered. Declared with the
                    /// stream: `stream list as list_each` names the
                    /// buffered method `list` and the incremental
                    /// method `list_each` (`macro_rules!` cannot build
                    /// identifiers; rpc-layer.md section 6).
                    pub fn $sdeliver(
                        &mut self,
                        tenant: u64,
                        epoch: u64,
                        req: &$sreq,
                        deadline: ::std::time::Duration,
                        now_ms: u64,
                        on_chunk: impl FnMut($srep, $crate::rpc::service::StreamChunkMeta) -> $crate::rpc::service::StreamNext,
                    ) -> ::std::result::Result<(), $crate::rpc::service::ClientError> {
                        self.inner.call_stream_with($stag, tenant, epoch, req, deadline, now_ms, on_chunk)
                    }
                )*
            }
        }
    };
}
