use laravel::Application;
use laravel::axum::{body::Body, extract::Path, http::StatusCode, response::Response};
use laravel::config::Env as AppEnv;
use tower::ServiceExt;
use worker::{Context, Env, HttpRequest, event};

fn main() {}

#[event(fetch)]
async fn fetch(request: HttpRequest, env: Env, _ctx: Context) -> worker::Result<Response> {
    let app_url = env.var("APP_URL")?.to_string();
    let app = Application::configure()
        .replace_env(AppEnv::from_iter([
            ("APP_URL", app_url.as_str()),
            ("CACHE_STORE", "memory"),
        ]))
        .with_routing(|routing, _| {
            routing.api(|routes| {
                routes.post("/echo/{name}", |Path(name): Path<String>, body: String| async move {
                    (
                        StatusCode::CREATED,
                        [("x-handler", "laravel")],
                        format!("{name}: {body}"),
                    )
                });
            });
        })
        .try_create()
        .map_err(|error| worker::Error::RustError(error.to_string()))?;
    app.boot()
        .await
        .map_err(|error| worker::Error::RustError(error.to_string()))?;
    Ok(app.into_router().oneshot(request.map(Body::new)).await?)
}
