//! Off-lane HTTP/HTTPS `/metrics`, `/healthz`, `/readyz`, and `/debug/*` server.

use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use morze_http::server::{HttpHandler, HttpResponseData, HttpServer, HttpServerConfig};
use morze_http::{query_param, HttpRequestHead};
use morze_logging::{LogControl, LogFormat, LogLevel};
use rustls::ServerConfig;
use subtle::ConstantTimeEq as _;
use tokio::runtime::Handle;

use crate::render::append_runtime_metrics;
use crate::MetricsRegistry;

/// Default line limit for `GET /debug/logs`.
pub const DEFAULT_DEBUG_LOG_LIMIT: usize = 100;

/// Maximum line limit accepted by `GET /debug/logs`.
pub const MAX_DEBUG_LOG_LIMIT: usize = 1024;

/// Default record limit for `GET /debug/trace`.
pub const DEFAULT_DEBUG_TRACE_LIMIT: usize = 256;

/// Maximum record limit accepted by `GET /debug/trace`.
pub const MAX_DEBUG_TRACE_LIMIT: usize = 4096;

/// Maximum HTTP request body accepted by [`MetricsServer`].
pub const METRICS_MAX_REQUEST_BYTES: usize = 4096;

/// Callback that returns up to `limit` recent structured log lines.
pub type DebugLogsFn = Arc<dyn Fn(usize, LogFormat) -> String + Send + Sync + 'static>;

/// Callback that returns up to `limit` recent trace ring records.
pub type DebugTraceFn = Arc<dyn Fn(usize) -> String + Send + Sync + 'static>;

/// Configuration for [`MetricsServer`].
pub struct MetricsServerConfig {
    pub bind_addr: SocketAddr,
    pub default_per_lane: bool,
    pub log_control: Option<Arc<LogControl>>,
    pub debug_logs_fn: Option<DebugLogsFn>,
    pub debug_trace_fn: Option<DebugTraceFn>,
    /// Optional bearer token required (`Authorization: Bearer <token>`) on `/debug/*` endpoints.
    ///
    /// When `None`, `/debug/*` endpoints are allowed only on loopback binds and
    /// return `403 Forbidden` on non-loopback binds.
    pub debug_auth_token: Option<String>,
    /// Allow `POST /debug/log-level` to set the log level to `off`.
    pub allow_debug_log_off: bool,
    /// Optional `rustls` server config enabling HTTPS (and mTLS if configured).
    pub tls_config: Option<Arc<ServerConfig>>,
    /// Optional shared off-lane `tokio` runtime handle.
    pub runtime: Option<Handle>,
}

impl MetricsServerConfig {
    pub fn new(bind_addr: SocketAddr) -> Self {
        Self {
            bind_addr,
            default_per_lane: false,
            log_control: None,
            debug_logs_fn: None,
            debug_trace_fn: None,
            debug_auth_token: None,
            allow_debug_log_off: false,
            tls_config: None,
            runtime: None,
        }
    }

    /// Load PEM certificate chain, private key, and optional client CA files
    /// (off-lane only) to enable HTTPS/mTLS on [`MetricsServer`].
    pub fn set_tls_pem_files(
        &mut self,
        cert_path: &std::path::Path,
        key_path: &std::path::Path,
        client_ca_path: Option<&std::path::Path>,
    ) -> Result<(), morze_http::tls::TlsError> {
        let cfg = morze_http::tls::build_server_config_pem_files(cert_path, key_path, client_ca_path)?;
        self.tls_config = Some(cfg);
        Ok(())
    }
}

/// Off-lane async HTTP/HTTPS metrics, health, readiness, and debug endpoint server.
pub struct MetricsServer {
    inner: HttpServer,
}

impl MetricsServer {
    /// Start the metrics server on `cfg.bind_addr`.
    pub fn start(registry: Arc<MetricsRegistry>, cfg: MetricsServerConfig) -> io::Result<Self> {
        let default_per_lane = cfg.default_per_lane;
        let log_control = cfg.log_control;
        let debug_logs_fn = cfg.debug_logs_fn;
        let debug_trace_fn = cfg.debug_trace_fn;
        let debug_auth_token = cfg.debug_auth_token;
        let allow_debug_log_off = cfg.allow_debug_log_off;
        let is_loopback_bind = cfg.bind_addr.ip().is_loopback();
        let accept_errors = Arc::new(AtomicU64::new(0));
        let accept_errors_for_handler = Arc::clone(&accept_errors);

        let handler: HttpHandler = Arc::new(move |head: &HttpRequestHead, body: &[u8]| {
            route_request(
                head,
                body,
                &registry,
                default_per_lane,
                log_control.as_deref(),
                debug_logs_fn.as_deref(),
                debug_trace_fn.as_deref(),
                debug_auth_token.as_deref(),
                allow_debug_log_off,
                is_loopback_bind,
                accept_errors_for_handler.load(Ordering::Relaxed),
            )
        });

        let http_cfg = HttpServerConfig {
            bind_addr: cfg.bind_addr,
            max_request_bytes: METRICS_MAX_REQUEST_BYTES,
            accept_errors,
            tls_config: cfg.tls_config,
            runtime: cfg.runtime,
            ..HttpServerConfig::default()
        };
        let inner = HttpServer::start(http_cfg, handler)?;
        Ok(Self { inner })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.inner.local_addr()
    }

    /// Return a handle to the off-lane `tokio` runtime hosting this server.
    pub fn runtime_handle(&self) -> &Handle {
        self.inner.runtime_handle()
    }

    /// Total listener accept errors observed by the underlying HTTP server.
    pub fn accept_errors(&self) -> u64 {
        self.inner.accept_errors()
    }

    pub fn shutdown(&mut self) {
        self.inner.shutdown();
    }
}

fn split_path_query(target: &str) -> (&str, &str) {
    match target.split_once('?') {
        Some((p, q)) => (p, q),
        None => (target, ""),
    }
}

fn parse_bool_flag(v: &str) -> bool {
    v == "1" || v.eq_ignore_ascii_case("true") || v.eq_ignore_ascii_case("yes")
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if b.is_empty() {
        return false;
    }
    let ha = ring::digest::digest(&ring::digest::SHA256, a);
    let hb = ring::digest::digest(&ring::digest::SHA256, b);
    bool::from(ha.as_ref().ct_eq(hb.as_ref()))
}

fn check_debug_auth(
    head: &HttpRequestHead,
    expected_token: Option<&str>,
    is_loopback_bind: bool,
) -> Option<HttpResponseData> {
    let Some(expected) = expected_token else {
        return if is_loopback_bind {
            None
        } else {
            Some(HttpResponseData::text(
                403,
                "Forbidden",
                b"debug endpoints require debug_auth_token on non-loopback bind\n".to_vec(),
            ))
        };
    };
    if expected.is_empty() {
        return Some(HttpResponseData::text(
            403,
            "Forbidden",
            b"debug auth token is empty\n".to_vec(),
        ));
    }
    let auth = head
        .headers
        .iter()
        .find(|h| h.name.eq_ignore_ascii_case("authorization"))
        .map(|h| h.value.as_str());
    let authorized = auth
        .and_then(|v| {
            let (scheme, token) = v.trim().split_once(' ')?;
            if !scheme.eq_ignore_ascii_case("bearer") {
                return None;
            }
            Some(token.trim())
        })
        .is_some_and(|tok| constant_time_eq(tok.as_bytes(), expected.as_bytes()));
    if authorized {
        None
    } else {
        Some(HttpResponseData::text(
            401,
            "Unauthorized",
            b"unauthorized\n".to_vec(),
        ))
    }
}

#[allow(clippy::too_many_arguments)]
fn route_request(
    head: &HttpRequestHead,
    body: &[u8],
    registry: &MetricsRegistry,
    default_per_lane: bool,
    log_control: Option<&LogControl>,
    debug_logs_fn: Option<&(dyn Fn(usize, LogFormat) -> String + Send + Sync)>,
    debug_trace_fn: Option<&(dyn Fn(usize) -> String + Send + Sync)>,
    debug_auth_token: Option<&str>,
    allow_debug_log_off: bool,
    is_loopback_bind: bool,
    accept_errors: u64,
) -> HttpResponseData {
    let (path, query) = split_path_query(&head.target);
    let is_get_or_head = head.method == "GET" || head.method == "HEAD";

    match path {
        "/" if is_get_or_head => {
            const INDEX: &[u8] = b"/metrics\n/metrics/lanes\n/healthz\n/readyz\n/debug/trace\n/debug/logs\n/debug/log-level\n";
            HttpResponseData::text(200, "OK", INDEX.to_vec())
        }
        "/metrics" if is_get_or_head => {
            let per_lane = match query_param(query, "per_lane") {
                Some(v) => parse_bool_flag(v),
                None => default_per_lane,
            };
            let mut rendered = registry.render_prometheus(per_lane);
            append_runtime_metrics(&mut rendered, registry, accept_errors, log_control);
            HttpResponseData::ok(
                "text/plain; version=0.0.4; charset=utf-8",
                rendered.into_bytes(),
            )
        }
        "/metrics/lanes" if is_get_or_head => {
            let mut rendered = registry.render_prometheus(true);
            append_runtime_metrics(&mut rendered, registry, accept_errors, log_control);
            HttpResponseData::ok(
                "text/plain; version=0.0.4; charset=utf-8",
                rendered.into_bytes(),
            )
        }
        "/healthz" if is_get_or_head => HttpResponseData::text(200, "OK", b"ok\n".to_vec()),
        "/readyz" if is_get_or_head => {
            if registry.is_ready() {
                HttpResponseData::text(200, "OK", b"ready\n".to_vec())
            } else {
                HttpResponseData::text(503, "Service Unavailable", b"not ready\n".to_vec())
            }
        }
        "/debug/log-level" => {
            if let Some(resp) = check_debug_auth(head, debug_auth_token, is_loopback_bind) {
                return resp;
            }
            let Some(ctrl) = log_control else {
                return HttpResponseData::text(
                    404,
                    "Not Found",
                    b"log control not configured\n".to_vec(),
                );
            };
            if is_get_or_head {
                if query_param(query, "set").is_some() {
                    HttpResponseData::text(
                        405,
                        "Method Not Allowed",
                        b"use POST to change log level\n".to_vec(),
                    )
                } else {
                    HttpResponseData::text(200, "OK", format!("{}\n", ctrl.get_level().as_str()))
                }
            } else if head.method == "POST" {
                let raw = std::str::from_utf8(body).unwrap_or("");
                match LogLevel::parse_level(raw) {
                    Some(LogLevel::Off) if !allow_debug_log_off => HttpResponseData::text(
                        400,
                        "Bad Request",
                        b"log level 'off' is disallowed\n".to_vec(),
                    ),
                    Some(level) => {
                        ctrl.set_level(level);
                        HttpResponseData::text(200, "OK", format!("{}\n", level.as_str()))
                    }
                    None => {
                        HttpResponseData::text(400, "Bad Request", b"invalid log level\n".to_vec())
                    }
                }
            } else {
                HttpResponseData::text(
                    405,
                    "Method Not Allowed",
                    b"method not allowed\n".to_vec(),
                )
            }
        }
        "/debug/logs" if is_get_or_head => {
            if let Some(resp) = check_debug_auth(head, debug_auth_token, is_loopback_bind) {
                return resp;
            }
            let Some(dump) = debug_logs_fn else {
                return HttpResponseData::text(
                    404,
                    "Not Found",
                    b"debug logs not configured\n".to_vec(),
                );
            };
            let limit = match query_param(query, "limit") {
                Some(v) => match v.parse::<usize>() {
                    Ok(n) => n.clamp(1, MAX_DEBUG_LOG_LIMIT),
                    Err(_) => {
                        return HttpResponseData::text(
                            400,
                            "Bad Request",
                            b"invalid limit\n".to_vec(),
                        );
                    }
                },
                None => DEFAULT_DEBUG_LOG_LIMIT,
            };
            let (format, content_type) = match query_param(query, "format") {
                None | Some("kv") => (LogFormat::Kv, "text/plain; charset=utf-8"),
                Some("json") => (LogFormat::Json, "application/x-ndjson; charset=utf-8"),
                Some(_) => {
                    return HttpResponseData::text(
                        400,
                        "Bad Request",
                        b"invalid format\n".to_vec(),
                    );
                }
            };
            HttpResponseData::ok(content_type, dump(limit, format).into_bytes())
        }
        "/debug/trace" if is_get_or_head => {
            if let Some(resp) = check_debug_auth(head, debug_auth_token, is_loopback_bind) {
                return resp;
            }
            let Some(dump) = debug_trace_fn else {
                return HttpResponseData::text(
                    404,
                    "Not Found",
                    b"debug trace not configured\n".to_vec(),
                );
            };
            let limit = match query_param(query, "limit") {
                Some(v) => match v.parse::<usize>() {
                    Ok(n) => n.clamp(1, MAX_DEBUG_TRACE_LIMIT),
                    Err(_) => {
                        return HttpResponseData::text(
                            400,
                            "Bad Request",
                            b"invalid limit\n".to_vec(),
                        );
                    }
                },
                None => DEFAULT_DEBUG_TRACE_LIMIT,
            };
            HttpResponseData::ok("text/plain; charset=utf-8", dump(limit).into_bytes())
        }
        _ => HttpResponseData::text(404, "Not Found", b"not found\n".to_vec()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn req_get(target: &str) -> HttpRequestHead {
        let (path, query) = split_path_query(target);
        HttpRequestHead {
            method: "GET".to_string(),
            target: target.to_string(),
            path: path.to_string(),
            query: query.to_string(),
            version: 1,
            headers: Vec::new(),
            content_length: None,
            chunked: false,
            keep_alive: false,
            expect_100_continue: false,
            range: None,
        }
    }

    #[test]
    fn debug_trace_endpoint_unconfigured_returns_404() {
        let reg = MetricsRegistry::new("svc", &[], &[], &[], 1);
        let resp = route_request(&req_get("/debug/trace"), &[], &reg, false, None, None, None, None, false, true, 0);
        assert_eq!(resp.status, 404);
    }

    #[test]
    fn debug_trace_endpoint_configured_handles_limit_and_invalid() {
        let reg = MetricsRegistry::new("svc", &[], &[], &[], 1);
        let dump = |limit: usize| format!("limit={limit}\n");
        let call = |target: &str| {
            route_request(&req_get(target), &[], &reg, false, None, None, Some(&dump), None, false, true, 0)
        };

        let resp = call("/debug/trace");
        assert_eq!(resp.status, 200);
        assert_eq!(resp.content_type, "text/plain; charset=utf-8");
        assert_eq!(resp.body, format!("limit={DEFAULT_DEBUG_TRACE_LIMIT}\n").into_bytes());

        let resp = call("/debug/trace?limit=5");
        assert_eq!(resp.status, 200);
        assert_eq!(resp.body, b"limit=5\n");

        // Clamping: 0 -> 1, > MAX -> MAX.
        let resp = call("/debug/trace?limit=0");
        assert_eq!(resp.status, 200);
        assert_eq!(resp.body, b"limit=1\n");

        let resp = call("/debug/trace?limit=99999");
        assert_eq!(resp.status, 200);
        assert_eq!(resp.body, format!("limit={MAX_DEBUG_TRACE_LIMIT}\n").into_bytes());

        // Invalid non-numeric limit -> 400.
        assert_eq!(call("/debug/trace?limit=abc").status, 400);
    }

    #[test]
    fn root_endpoint_lists_all_routes() {
        let reg = MetricsRegistry::new("svc", &[], &[], &[], 1);
        let resp = route_request(&req_get("/"), &[], &reg, false, None, None, None, None, false, true, 0);
        assert_eq!(resp.status, 200);
        assert_eq!(resp.content_type, "text/plain; charset=utf-8");
        let body = String::from_utf8(resp.body).unwrap();
        for route in [
            "/metrics",
            "/metrics/lanes",
            "/healthz",
            "/readyz",
            "/debug/trace",
            "/debug/logs",
            "/debug/log-level",
        ] {
            assert!(body.contains(route), "missing {route} in index:\n{body}");
        }
    }

    #[test]
    fn constant_time_eq_handles_empty_and_length_mismatch() {
        assert!(!constant_time_eq(b"", b""));
        assert!(!constant_time_eq(b"abc", b""));
        assert!(!constant_time_eq(b"abc", b"abcd"));
        assert!(!constant_time_eq(b"abcd", b"abc"));
        assert!(!constant_time_eq(b"abc", b"abd"));
        assert!(constant_time_eq(b"s3cr3t", b"s3cr3t"));
    }

    #[test]
    fn debug_endpoints_auth_policy() {
        let reg = MetricsRegistry::new("svc", &[], &[], &[], 1);
        let ctrl = LogControl::new(LogLevel::Info, 1);
        let dump_logs = |_limit: usize, _fmt: LogFormat| "logline\n".to_string();
        let dump_trace = |_limit: usize| "traceline\n".to_string();
        let call = |head: &HttpRequestHead, body: &[u8], tok: Option<&str>, allow_off: bool, loopback: bool| {
            route_request(
                head, body, &reg, false, Some(&ctrl), Some(&dump_logs), Some(&dump_trace),
                tok, allow_off, loopback, 0,
            )
        };

        for path in ["/debug/log-level", "/debug/logs", "/debug/trace"] {
            assert_eq!(call(&req_get(path), &[], None, false, true).status, 200);
            assert_eq!(call(&req_get(path), &[], None, false, false).status, 403);
            assert_eq!(call(&req_get(path), &[], Some("s3cr3t"), false, false).status, 401);
        }
        assert_eq!(call(&req_get("/debug/logs"), &[], Some(""), false, true).status, 403);

        for bad_tok in ["wrong!", "short", "much-longer-token"] {
            let mut bad = req_get("/debug/logs");
            bad.headers.push(morze_http::Header {
                name: "Authorization".to_string(),
                value: format!("Bearer {bad_tok}"),
            });
            assert_eq!(call(&bad, &[], Some("s3cr3t"), false, false).status, 401);
        }

        // Non-debug path still accessible without token on non-loopback.
        assert_eq!(call(&req_get("/metrics"), &[], Some("s3cr3t"), false, false).status, 200);

        // Correct token on non-loopback -> 200.
        let mut ok = req_get("/debug/trace");
        ok.headers.push(morze_http::Header {
            name: "Authorization".to_string(),
            value: "Bearer s3cr3t".to_string(),
        });
        assert_eq!(call(&ok, &[], Some("s3cr3t"), false, false).status, 200);

        // POST off disallowed by default, allowed when opted in.
        let mut post_off = req_get("/debug/log-level");
        post_off.method = "POST".to_string();
        post_off.headers.push(morze_http::Header {
            name: "Authorization".to_string(),
            value: "Bearer s3cr3t".to_string(),
        });
        assert_eq!(call(&post_off, b"off", Some("s3cr3t"), false, false).status, 400);
        assert_eq!(ctrl.get_level(), LogLevel::Info);
        assert_eq!(call(&post_off, b"off", Some("s3cr3t"), true, false).status, 200);
        assert_eq!(ctrl.get_level(), LogLevel::Off);
    }

    #[test]
    fn runtime_metrics_appended_to_prometheus_output() {
        let reg = MetricsRegistry::new("svc", &[], &[], &[], 1);
        let ctrl = LogControl::new(LogLevel::Info, 1);
        let resp = route_request(&req_get("/metrics"), &[], &reg, false, Some(&ctrl), None, None, None, false, true, 7);
        assert_eq!(resp.status, 200);
        let body = String::from_utf8(resp.body).unwrap();
        assert!(body.contains("svc_http_accept_errors_total 7\n"), "{body}");
        assert!(body.contains("svc_log_dropped_events_total 0\n"), "{body}");
        assert!(body.contains("svc_log_write_errors_total 0\n"), "{body}");
        assert!(body.contains("svc_log_written_events_total 0\n"), "{body}");
    }
}
