//! The parts of the application that the core needs: Laravel Cloud's socket, shutdown, the
//! process's host, and the tracing targets.

pub mod cloud;
mod hosting;
pub mod shutdown;
pub mod telemetry;

pub use self::hosting::Host;

#[cfg(not(target_os = "emscripten"))]
#[doc(hidden)]
pub use tokio::task::spawn_blocking as blocking;

/// Runs a synchronous job on the guest's single executor thread.
#[cfg(target_os = "emscripten")]
#[doc(hidden)]
pub fn blocking<F, T>(function: F) -> tokio::task::JoinHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    tokio::spawn(async move { function() })
}
