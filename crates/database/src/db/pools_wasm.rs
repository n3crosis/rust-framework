//! Request-scoped SQLx pools for WebAssembly / edge isolates and per-request URL overrides.

use std::any::Any;
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use sqlx::Pool;
use sqlx::pool::PoolOptions;
use tokio::sync::OnceCell;

use crate::config::database::{Endpoint, Source};
use crate::{Error, Result};

use super::super::routing::RoutingState;
use super::super::{Backend, Entry};
use super::{
    Host, Lease, ManagedPools, Mode, Parking, TEST_ACQUIRE_TIMEOUT, host_endpoint, is_connection_refused, lease,
    random_index, shuffled_targets, test_pool,
};

type GroupCell = Arc<OnceCell<Arc<dyn ManagedPools>>>;

#[derive(Default)]
struct RequestPools {
    groups: Mutex<HashMap<u64, GroupCell>>,
}

impl RequestPools {
    fn cell(&self, group_id: u64) -> GroupCell {
        Arc::clone(
            self.groups
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .entry(group_id)
                .or_insert_with(|| Arc::new(OnceCell::new())),
        )
    }
}

impl Drop for RequestPools {
    fn drop(&mut self) {
        let groups = std::mem::take(&mut *self.groups.lock().unwrap_or_else(PoisonError::into_inner));
        for cell in groups.into_values() {
            if let Some(pools) = cell.get() {
                pools.close_now();
            }
        }
    }
}

pub(super) fn is_scoped(entry: &Entry) -> bool {
    cfg!(target_os = "emscripten") || crate::wasm::database_url(&entry.name).is_some()
}

pub(super) async fn native_pool<DB: Backend>(
    group_id: u64,
    mode: &Mode,
    entry: &Entry,
    endpoint: Option<&Endpoint>,
) -> Result<Pool<DB>> {
    let cell = crate::wasm::local::<RequestPools>().cell(group_id);
    let pools = scoped_pools::<DB>(&cell, mode, entry, endpoint).await?;
    Ok(pools[0].pool.clone())
}

pub(super) async fn acquire<DB: Backend>(
    group_id: u64,
    mode: &Mode,
    entry: &Entry,
    endpoint: Option<&Endpoint>,
    state: Option<&RoutingState>,
) -> Result<Lease<DB>> {
    let cell = crate::wasm::local::<RequestPools>().cell(group_id);
    let pools = scoped_pools::<DB>(&cell, mode, entry, endpoint).await?;
    let start = preferred(group_id, state, pools.len())?;
    let mut last_error = sqlx::Error::PoolClosed;
    let mut last_host = None;
    for offset in 0..pools.len() {
        let index = (start + offset) % pools.len();
        let deadline = tokio::time::Instant::now() + *entry.config.acquire_timeout;
        match lease(&pools[index], deadline).await {
            Ok(connection) => {
                if let Some(state) = state {
                    *state.reader.lock().unwrap_or_else(PoisonError::into_inner) = Some((group_id, index));
                }
                return Ok(connection);
            }
            Err(error) => {
                last_error = error;
                last_host = Some(&pools[index]);
            }
        }
    }

    let held = pools.iter().any(|host| host.pool.size() > 0);
    let context = if is_connection_refused(&last_error) {
        match last_host.and_then(|host| host_endpoint::<DB>(&host.pool.connect_options())) {
            Some(address) => format!(
                "couldn't connect to database `{}` at `{address}`; make sure the database server is running",
                entry.name
            ),
            None => format!(
                "couldn't connect to database `{}`; make sure the database server is running",
                entry.name
            ),
        }
    } else if matches!(mode, Mode::Test { .. }) && held && matches!(last_error, sqlx::Error::PoolTimedOut) {
        format!(
            "couldn't acquire a connection to database `{}`: a test that refreshes the database runs on \
             one connection, and an unfinished transaction or query is holding it",
            entry.name
        )
    } else {
        format!("couldn't acquire a connection to database `{}`", entry.name)
    };
    use crate::error::ErrorInternals as _;

    Err(crate::Error::wrap(last_error, context))
}

fn preferred(group_id: u64, state: Option<&RoutingState>, count: usize) -> Result<usize> {
    let Some(state) = state else {
        return Ok(0);
    };
    let mut reader = state.reader.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some((id, index)) = *reader
        && id == group_id
    {
        return Ok(index);
    }
    let index = random_index(count)?;
    *reader = Some((group_id, index));
    Ok(index)
}

async fn scoped_pools<'a, DB: Backend>(
    cell: &'a OnceCell<Arc<dyn ManagedPools>>,
    mode: &Mode,
    entry: &Entry,
    endpoint: Option<&Endpoint>,
) -> Result<&'a Vec<Host<DB>>> {
    if entry.lifecycle.is_closed() {
        return Err(sqlx::Error::PoolClosed.into());
    }
    let pools = cell
        .get_or_try_init(|| async {
            Ok::<_, Error>(Arc::new(build_pools::<DB>(entry, endpoint, mode)?) as Arc<dyn ManagedPools>)
        })
        .await?;

    (&**pools as &dyn Any)
        .downcast_ref::<Vec<Host<DB>>>()
        .ok_or_else(|| crate::error::fail("database pool backend mismatch"))
}

fn build_pools<DB: Backend>(entry: &Entry, endpoint: Option<&Endpoint>, mode: &Mode) -> Result<Vec<Host<DB>>> {
    let config = &entry.config;
    let override_source = crate::wasm::database_url(&entry.name).map(Source::Url);
    let effective_source = override_source.as_ref().unwrap_or(&config.source);
    let effective_endpoint = if override_source.is_some() { None } else { endpoint };

    let targets = match mode.database() {
        Some(database) => vec![(Cow::Borrowed(database), None)],
        None => shuffled_targets(effective_source, effective_endpoint)?,
    };
    if targets.iter().any(|(source, _)| !DB::accepts(source)) {
        return Err(crate::error::fail(format!(
            "database endpoint for `{}` doesn't use {}",
            entry.name,
            DB::NAME
        )));
    }
    if config.max_connections == 0 {
        return Err(crate::error::fail(
            "database `max_connections` must be greater than zero",
        ));
    }
    if config.time_precision > 6 {
        return Err(crate::error::fail(format!(
            "database `time_precision` must be 6 or less, not {}: databases keep at most microseconds",
            config.time_precision
        )));
    }

    targets
        .into_iter()
        .map(|(source, host)| {
            let options = DB::options(&source, &entry.base_path, host)?;
            let statements = Arc::new(config.init_sql.clone());
            let pool = match mode {
                Mode::Configured => PoolOptions::<DB>::new()
                    .max_connections(config.max_connections)
                    .acquire_timeout(*config.acquire_timeout)
                    // Spawn no background idle/lifetime reaper task on an isolate's per-request event loop.
                    .idle_timeout(None)
                    .max_lifetime(None)
                    .test_before_acquire(false)
                    .after_connect(move |connection, _| {
                        let statements = Arc::clone(&statements);
                        Box::pin(async move { DB::initialize(connection, &statements).await })
                    }),
                Mode::Test { pinned, .. } => {
                    let _ = Duration::ZERO;
                    let _ = TEST_ACQUIRE_TIMEOUT;
                    test_pool(config, statements, *pinned)
                }
            };
            let parking = matches!(mode, Mode::Configured).then(|| Parking::without_sweep(config.max_connections));
            Ok(Host {
                pool: pool.min_connections(0).connect_lazy_with(options),
                parking,
            })
        })
        .collect()
}
