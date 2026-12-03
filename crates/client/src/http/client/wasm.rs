//! Emscripten / WebAssembly transport defaults for `reqwest`.

#[cfg(target_os = "emscripten")]
struct AsyncResolver;

#[cfg(target_os = "emscripten")]
impl reqwest::dns::Resolve for AsyncResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().to_owned();
        Box::pin(async move {
            let addrs: Vec<_> = tokio::net::lookup_host((host.as_str(), 0)).await?.collect();
            Ok(Box::new(addrs.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

/// Build a `reqwest::ClientBuilder` preconfigured for the current target.
///
/// On `wasm32-unknown-emscripten`, disables cross-request idle socket pooling (which violates
/// Cloudflare Workers' per-request I/O isolation) and replaces `GaiResolver` (which spawns OS
/// blocking threads) with Tokio's non-blocking `lookup_host` resolver.
pub fn builder() -> reqwest::ClientBuilder {
    let builder = reqwest::Client::builder();
    #[cfg(target_os = "emscripten")]
    let builder = builder
        .pool_max_idle_per_host(0)
        .dns_resolver(std::sync::Arc::new(AsyncResolver));
    builder
}
