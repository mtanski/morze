//! Isolated off-lane `tokio` runtime for observability servers and background async work.
//!
//! Data-plane reactor lanes stay strictly single-threaded on `io_uring`. Exposed
//! HTTP/HTTPS endpoints (metrics, readiness, debug inspection) and future async
//! control tasks run on an [`OffLaneRuntime`] thread guarded against ever
//! starting or joining inside a reactor lane.

use std::io;
use std::sync::mpsc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use tokio::runtime::{Builder, Handle};
use tokio::sync::watch;
use tokio::task::JoinHandle as TaskJoinHandle;

/// Configuration for [`OffLaneRuntime`].
#[derive(Debug, Clone)]
pub struct OffLaneRuntimeConfig {
    /// OS thread name (or worker thread prefix when `worker_threads > 1`).
    pub thread_name: String,
    /// Number of `tokio` worker threads. Values `<= 1` use a current-thread runtime.
    pub worker_threads: usize,
    /// Grace period when shutting down pending background tasks.
    pub shutdown_timeout: Duration,
}

impl Default for OffLaneRuntimeConfig {
    fn default() -> Self {
        Self {
            thread_name: "morze-offlane-tokio".to_string(),
            worker_threads: 1,
            shutdown_timeout: Duration::from_secs(1),
        }
    }
}

/// Owned handle to a dedicated off-lane `tokio` runtime thread.
///
/// Cloning [`Self::handle`] lets multiple servers and async background tasks
/// share a single off-lane runtime without touching data-plane reactor lanes.
pub struct OffLaneRuntime {
    handle: Handle,
    shutdown_tx: watch::Sender<bool>,
    thread: Option<JoinHandle<()>>,
}

impl OffLaneRuntime {
    /// Start a single-threaded off-lane `tokio` runtime named `thread_name`.
    pub fn start(thread_name: impl Into<String>) -> io::Result<Self> {
        Self::with_config(OffLaneRuntimeConfig {
            thread_name: thread_name.into(),
            ..OffLaneRuntimeConfig::default()
        })
    }

    /// Start an off-lane `tokio` runtime with explicit configuration.
    pub fn with_config(cfg: OffLaneRuntimeConfig) -> io::Result<Self> {
        reactor::assert_not_in_reactor_lane("OffLaneRuntime::start");

        let (handle_tx, handle_rx) = mpsc::sync_channel::<io::Result<Handle>>(1);
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let thread_name = cfg.thread_name;
        let worker_threads = cfg.worker_threads;
        let shutdown_timeout = cfg.shutdown_timeout;

        let thread = thread::Builder::new()
            .name(thread_name.clone())
            .spawn(move || {
                debug_assert!(
                    !reactor::in_reactor_lane(),
                    "off-lane tokio runtime thread must not be a reactor lane"
                );
                let rt_res = if worker_threads <= 1 {
                    Builder::new_current_thread().enable_all().build()
                } else {
                    Builder::new_multi_thread()
                        .worker_threads(worker_threads)
                        .thread_name(thread_name)
                        .enable_all()
                        .build()
                };
                let rt = match rt_res {
                    Ok(rt) => rt,
                    Err(e) => {
                        let _ = handle_tx.send(Err(e));
                        return;
                    }
                };
                if handle_tx.send(Ok(rt.handle().clone())).is_err() {
                    return;
                }
                rt.block_on(async move {
                    while !*shutdown_rx.borrow() {
                        if shutdown_rx.changed().await.is_err() {
                            break;
                        }
                    }
                });
                rt.shutdown_timeout(shutdown_timeout);
            })?;

        let handle = match handle_rx.recv() {
            Ok(Ok(h)) => h,
            Ok(Err(e)) => {
                let _ = thread.join();
                return Err(e);
            }
            Err(_) => {
                let _ = thread.join();
                return Err(io::Error::other(
                    "off-lane tokio runtime thread exited during startup",
                ));
            }
        };

        Ok(Self {
            handle,
            shutdown_tx,
            thread: Some(thread),
        })
    }

    /// Return a cloneable handle to the underlying `tokio` runtime.
    #[inline]
    pub fn handle(&self) -> &Handle {
        &self.handle
    }

    /// Spawn a future onto this off-lane `tokio` runtime.
    #[inline]
    pub fn spawn<F>(&self, future: F) -> TaskJoinHandle<F::Output>
    where
        F: std::future::Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.handle.spawn(future)
    }

    /// Signal the runtime to stop and join its thread. Safe to call more than once.
    pub fn shutdown(&mut self) {
        if !std::thread::panicking() {
            reactor::assert_not_in_reactor_lane("OffLaneRuntime::shutdown");
        }
        let _ = self.shutdown_tx.send(true);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for OffLaneRuntime {
    fn drop(&mut self) {
        self.shutdown();
    }
}
