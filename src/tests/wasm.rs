//! Tests for `wasm` edge-isolate request scopes and Cloudflare Workers hooks.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::extract::ConnectInfo;
use tower::Service as _;

use crate::Application;
use crate::config::Env;
use crate::http::Request;
use crate::routing::Router;
use crate::wasm::{self, Scope};

#[derive(Debug, PartialEq, Eq)]
struct EdgeEnv(&'static str);

#[test]
fn prepare_request_extracts_cf_connecting_ip_without_clobbering_existing_peer() {
    let mut req = http::Request::builder()
        .uri("/ping")
        .header("cf-connecting-ip", "203.0.113.42")
        .body(())
        .unwrap();
    wasm::prepare_request(&mut req);

    let info = req.extensions().get::<ConnectInfo<SocketAddr>>().unwrap();
    assert_eq!(info.0.ip(), IpAddr::V4(Ipv4Addr::new(203, 0, 113, 42)));

    let existing = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 7)), 8443);
    req.extensions_mut().insert(ConnectInfo(existing));
    wasm::prepare_request(&mut req);
    assert_eq!(req.extensions().get::<ConnectInfo<SocketAddr>>().unwrap().0, existing);
}

#[tokio::test]
async fn scope_propagates_extensions_ip_and_wait_until_across_requests() {
    let app = Application::configure()
        .replace_env(Env::from_iter([("APP_KEY", "")]))
        .with_routing(|routing, _| {
            routing.api(|route: &mut Router| {
                route.get("/edge", |request: Request| async move {
                    let binding = wasm::extension::<EdgeEnv>().expect("edge extension in handler").0;
                    let spawned = crate::task::spawn(async {
                        wasm::extension::<EdgeEnv>().expect("edge extension in spawned task").0
                    })
                    .await
                    .unwrap();
                    assert_eq!(binding, spawned);

                    crate::task::background(async move {
                        let bg = wasm::extension::<EdgeEnv>().expect("edge extension in wait_until").0;
                        assert_eq!(bg, binding);
                        Ok(())
                    })
                    .unwrap();

                    let ip = request.ip();
                    format!("{binding}:{ip}")
                });
            });
        })
        .create();
    app.boot().await.unwrap();

    let deferred: Arc<Mutex<Vec<_>>> = Arc::new(Mutex::new(Vec::new()));
    let deferred_sink = Arc::clone(&deferred);

    let mut req = http::Request::builder()
        .uri("/api/edge")
        .header("cf-connecting-ip", "192.0.2.99")
        .body(Body::empty())
        .unwrap();
    wasm::prepare_request(&mut req);

    let mut router = app.into_router();
    let response = Scope::new()
        .extension(EdgeEnv("worker-binding"))
        .wait_until(move |fut| {
            deferred_sink.lock().unwrap().push(fut);
        })
        .run(router.call(req))
        .await
        .unwrap();

    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();
    assert_eq!(&bytes[..], b"worker-binding:192.0.2.99");

    let tasks = std::mem::take(&mut *deferred.lock().unwrap());
    assert_eq!(tasks.len(), 1, "background work must be routed into Scope::wait_until");
    for task in tasks {
        task.await;
    }
}

#[cfg(feature = "database-sqlite")]
#[tokio::test]
async fn scope_database_url_isolates_per_request_connections_on_shared_application() {
    let dir = std::env::temp_dir().join(format!(
        "laravel-wasm-scope-test-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let tenant_a = format!("sqlite://{}?mode=rwc", dir.join("a.sqlite").display());
    let tenant_b = format!("sqlite://{}?mode=rwc", dir.join("b.sqlite").display());

    let app = Application::configure()
        .replace_env(Env::from_iter([
            ("APP_KEY", ""),
            ("DB_CONNECTION", "sqlite"),
            ("DATABASE_URL", "sqlite::memory:"),
        ]))
        .with_routing(|routing, _| {
            routing.api(|route: &mut Router| {
                route.post(
                    "/seed/{name}",
                    |axum::extract::Path(name): axum::extract::Path<String>| async move {
                        crate::db::query!("CREATE TABLE IF NOT EXISTS tenant (name TEXT NOT NULL)")
                            .statement()
                            .await
                            .unwrap();
                        crate::db::query!("INSERT INTO tenant (name) VALUES ({name})")
                            .statement()
                            .await
                            .unwrap();
                        "ok"
                    },
                );
                route.get("/whoami", || async {
                    let rows = crate::db::query!("SELECT name FROM tenant").select().await.unwrap();
                    rows[0].try_get::<String>("name").unwrap()
                });
            });
        })
        .create();
    app.boot().await.unwrap();

    for (url, tenant) in [(&tenant_a, "alpha"), (&tenant_b, "bravo")] {
        let mut router = app.clone().into_router();
        let req = http::Request::builder()
            .method("POST")
            .uri(format!("/api/seed/{tenant}"))
            .body(Body::empty())
            .unwrap();
        let res = Scope::new()
            .default_database_url(url.clone())
            .run(router.call(req))
            .await
            .unwrap();
        assert_eq!(res.status(), http::StatusCode::OK);
    }

    for (url, expected) in [(&tenant_a, "alpha"), (&tenant_b, "bravo")] {
        let mut router = app.clone().into_router();
        let req = http::Request::builder().uri("/api/whoami").body(Body::empty()).unwrap();
        let res = Scope::new()
            .default_database_url(url.clone())
            .run(router.call(req))
            .await
            .unwrap();
        let body = axum::body::to_bytes(res.into_body(), usize::MAX).await.unwrap();
        assert_eq!(std::str::from_utf8(&body).unwrap(), expected);
    }

    std::fs::remove_dir_all(dir).unwrap();
}
