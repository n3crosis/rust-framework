//! Request-scoped runtime hooks for WebAssembly and edge isolates, such as Cloudflare Workers.
//!
//! Edge runtimes reuse one WebAssembly isolate across requests while forbidding cross-request
//! socket reuse and cancelling detached work once the HTTP response finishes. Wrap each incoming
//! request in a [`Scope`] to bind per-request connection strings (such as Cloudflare Hyperdrive),
//! forward [`task::background`](crate::task::background) tasks to `ctx.wait_until(..)`, and pass
//! typed host bindings (such as `worker::send::SendWrapper<worker::Env>`) to custom drivers:
//!
//! ```no_run
//! use laravel::wasm::{self, Scope};
//! use tower::Service;
//!
//! # async fn handle(mut router: laravel::axum::Router, mut req: laravel::axum::extract::Request) {
//! wasm::prepare_request(&mut req);
//! let _response = Scope::new()
//!     .default_database_url("postgres://user:pass@hyperdrive.local:5432/app")
//!     .run(router.call(req))
//!     .await;
//! # }
//! ```

use std::net::{IpAddr, SocketAddr};

use axum::extract::ConnectInfo;

#[doc(inline)]
pub use laravel_core::wasm::{Scope, extension};

const CF_CONNECTING_IP: http::HeaderName = http::HeaderName::from_static("cf-connecting-ip");

/// Populate `ConnectInfo<SocketAddr>` from Cloudflare's `CF-Connecting-IP` header when an edge
/// runtime delivers an `http::Request` without peer socket metadata.
pub fn prepare_request<B>(request: &mut http::Request<B>) {
    if request.extensions().get::<ConnectInfo<SocketAddr>>().is_some() {
        return;
    }
    let Some(ip) = request
        .headers()
        .get(&CF_CONNECTING_IP)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<IpAddr>().ok())
    else {
        return;
    };
    request.extensions_mut().insert(ConnectInfo(SocketAddr::new(ip, 0)));
}
