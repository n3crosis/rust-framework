//! Request-scoped runtime hooks for WebAssembly and edge isolates, such as Cloudflare Workers.

use std::any::Any;
use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};

use futures_util::future::BoxFuture;

use crate::context::{Context, Internals};
use crate::type_map::TypeMap;

type WaitUntil = Arc<dyn Fn(BoxFuture<'static, ()>) + Send + Sync>;

tokio::task_local! {
    static CURRENT: Option<Scope>;
}

/// Request-scoped bindings and isolate hooks for one edge invocation.
///
/// Edge runtimes such as Cloudflare Workers reuse one WebAssembly isolate across requests while
/// forbidding cross-request I/O reuse and cancelling detached tasks once the response finishes.
/// Wrap each incoming invocation in a [`Scope`] to bind per-request database URLs (such as
/// Cloudflare Hyperdrive's), register a `wait_until` spawner for [`task::background`](crate::task::background),
/// and expose typed host handles (such as `worker::send::SendWrapper<worker::Env>`) to custom
/// cache, session, queue, and workflow drivers.
#[derive(Clone, Default)]
pub struct Scope {
    inner: Arc<Inner>,
}

#[derive(Default)]
struct Inner {
    default_database_url: Option<String>,
    database_urls: HashMap<String, String>,
    wait_until: Option<WaitUntil>,
    extensions: TypeMap,
    locals: Locals,
}

#[derive(Default)]
struct Locals(Mutex<TypeMap>);

impl Locals {
    fn get<T: Default + Send + Sync + 'static>(&self) -> Arc<T> {
        let mut guard = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(existing) = guard.shared::<T>() {
            return existing;
        }
        let created = Arc::new(T::default());
        guard.insert_shared(Arc::clone(&created));
        created
    }
}

impl fmt::Debug for Scope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Scope")
            .field("has_default_database_url", &self.inner.default_database_url.is_some())
            .field("database_urls", &self.inner.database_urls.keys().collect::<Vec<_>>())
            .field("has_wait_until", &self.inner.wait_until.is_some())
            .field("extensions", &self.inner.extensions)
            .finish_non_exhaustive()
    }
}

impl Scope {
    /// Create an empty request scope.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Override the URL of the application's default database connection for this scope.
    ///
    /// Connections opened under this scope stay isolated to the scope and close when the scope
    /// (including any streamed response body or `wait_until` task) finishes.
    #[must_use]
    pub fn default_database_url(mut self, url: impl Into<String>) -> Self {
        Arc::make_mut(&mut self.inner).default_database_url = Some(url.into());
        self
    }

    /// Override the URL of the named database connection for this scope.
    #[must_use]
    pub fn database_url(mut self, connection: impl Into<String>, url: impl Into<String>) -> Self {
        Arc::make_mut(&mut self.inner)
            .database_urls
            .insert(connection.into(), url.into());
        self
    }

    /// Register the host's deferred-work spawner, such as Cloudflare Workers' `ctx.wait_until(..)`,
    /// so [`task::background`](crate::task::background) and after-commit callbacks outlive the
    /// HTTP response cleanly.
    #[must_use]
    pub fn wait_until<F>(mut self, spawner: F) -> Self
    where
        F: Fn(BoxFuture<'static, ()>) + Send + Sync + 'static,
    {
        Arc::make_mut(&mut self.inner).wait_until = Some(Arc::new(spawner));
        self
    }

    /// Attach a request-scoped value, such as `SendWrapper<worker::Env>`, retrievable anywhere in
    /// the request via [`extension`].
    #[must_use]
    pub fn extension<T: Send + Sync + 'static>(mut self, value: T) -> Self {
        Arc::make_mut(&mut self.inner).extensions.insert(value);
        self
    }

    /// Run `future` inside this scope.
    pub fn run<F: Future>(self, future: F) -> impl Future<Output = F::Output> {
        CURRENT.scope(Some(self), future)
    }

    #[doc(hidden)]
    #[must_use]
    pub fn current() -> Option<Self> {
        CURRENT
            .try_with(Clone::clone)
            .ok()
            .flatten()
            .or_else(|| Context::with_current(Context::wasm).flatten())
    }
}

impl Clone for Inner {
    fn clone(&self) -> Self {
        Self {
            default_database_url: self.default_database_url.clone(),
            database_urls: self.database_urls.clone(),
            wait_until: self.wait_until.clone(),
            extensions: self.extensions.clone(),
            locals: Locals::default(),
        }
    }
}

/// Read a request-scoped extension value attached with [`Scope::extension`].
#[must_use]
pub fn extension<T: Send + Sync + 'static>() -> Option<Arc<T>> {
    Scope::current()?.inner.extensions.shared::<T>()
}

#[doc(hidden)]
pub fn restore<F: Future>(scope: Option<Scope>, future: F) -> impl Future<Output = F::Output> {
    CURRENT.scope(scope, future)
}

#[doc(hidden)]
pub fn sync_restore<R>(scope: Option<Scope>, function: impl FnOnce() -> R) -> R {
    CURRENT.sync_scope(scope, function)
}

#[doc(hidden)]
#[must_use]
pub fn has_wait_until() -> bool {
    Scope::current().is_some_and(|scope| scope.inner.wait_until.is_some())
}

#[doc(hidden)]
pub fn spawn_wait_until(future: BoxFuture<'static, ()>) -> bool {
    let Some(scope) = Scope::current() else {
        return false;
    };
    let Some(spawner) = &scope.inner.wait_until else {
        return false;
    };
    spawner(future);
    true
}

#[doc(hidden)]
#[must_use]
pub fn database_url(connection: &str) -> Option<String> {
    let scope = Scope::current()?;
    if let Some(url) = scope.inner.database_urls.get(connection) {
        return Some(url.clone());
    }
    let is_default = Context::with_current(|ctx| ctx.config().database.default == connection).unwrap_or(false);
    if is_default {
        return scope.inner.default_database_url.clone();
    }
    None
}

#[doc(hidden)]
#[must_use]
pub fn local<T: Default + Send + Sync + 'static>() -> Arc<T> {
    if let Some(scope) = Scope::current() {
        return scope.inner.locals.get::<T>();
    }
    Context::expect("laravel::wasm::local()").local::<T>()
}

#[doc(hidden)]
#[allow(dead_code)]
pub type ErasedCleanup = Box<dyn Any + Send + Sync>;
