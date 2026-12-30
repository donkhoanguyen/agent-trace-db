//! Answer queries over HTTP, for several clients at once.
//!
//! `POST /` takes the same JSON as `serve` and returns tab-separated text. A failure
//! before the first row gives a status code and a message. A failure after that cuts
//! the answer short, so the client sees an incomplete HTTP body.
//!
//! A burst must not stop the server. Only `queries` requests run at once. The others
//! wait in line, up to `waiting` of them. The server refuses the rest with 503. The
//! session's memory pool stops a query that needs more memory than is left.
use anyhow::{Context, Result, ensure};
use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use datafusion::common::DataFusionError;
use futures::StreamExt;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, Semaphore};

use crate::serve::{Request, chunks};
use crate::tables::Live;

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// Queries that run at the same time.
    pub queries: usize,
    /// Queries that may wait for their turn.
    pub waiting: usize,
}

#[derive(Clone)]
struct Server {
    store: Arc<Mutex<Live>>,
    /// One permit per query that runs.
    running: Arc<Semaphore>,
    /// One permit per query that runs or waits.
    accepted: Arc<Semaphore>,
}

/// Serve until the process stops. There is no login, so only accept local addresses.
pub async fn listen(store: Live, address: SocketAddr, limits: Limits) -> Result<()> {
    ensure!(
        address.ip().is_loopback(),
        "The server has no login. Use an address such as 127.0.0.1"
    );
    ensure!(limits.queries > 0, "At least one query must be able to run");
    ensure!(
        limits.queries.saturating_add(limits.waiting) <= Semaphore::MAX_PERMITS,
        "The query and waiting limits are too large"
    );
    let listener = TcpListener::bind(address)
        .await
        .with_context(|| address.to_string())?;
    // A test can ask for port 0 and read the real port here.
    println!("http://{}", listener.local_addr()?);
    axum::serve(listener, router(store, limits)).await?;
    Ok(())
}

pub fn router(store: Live, limits: Limits) -> Router {
    let server = Server {
        store: Arc::new(Mutex::new(store)),
        running: Arc::new(Semaphore::new(limits.queries)),
        accepted: Arc::new(Semaphore::new(limits.queries + limits.waiting)),
    };
    Router::new()
        .route("/", post(answer))
        .route("/ping", get(|| async { "Ok.\n" }))
        .layer(DefaultBodyLimit::max(1 << 20))
        .with_state(server)
}

async fn answer(State(server): State<Server>, body: Bytes) -> Response {
    let Ok(place) = server.accepted.clone().try_acquire_owned() else {
        return refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            "Too many queries are waiting",
        );
    };
    let Ok(turn) = server.running.clone().acquire_owned().await else {
        return refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            "The server is shutting down",
        );
    };
    let mut request: Request = match serde_json::from_slice(&body) {
        Ok(request) => request,
        Err(error) => return refuse(StatusCode::BAD_REQUEST, &error.to_string()),
    };
    // A client must not change the shared session or write a file with COPY.
    request.options = request
        .options
        .with_allow_ddl(false)
        .with_allow_dml(false)
        .with_allow_statements(false);
    // Steps can arrive while we run. This query keeps the parts that it starts with.
    let latest = server.store.lock().await.latest().await;
    let ctx = match latest {
        Ok(ctx) => ctx,
        Err(error) => return failed(&error),
    };
    let mut parts = match chunks(&ctx, request).await {
        Ok(parts) => parts,
        Err(error) => return failed(&error),
    };
    // Wait for the first rows, so most failures still get a status code.
    let first = match parts.next().await {
        Some(Err(error)) => return failed(&error),
        first => first,
    };
    let rest = futures::stream::iter(first).chain(parts);
    let text = rest.map(move |part| {
        // Keep the places until the last byte is sent or the client leaves.
        let _held = (&place, &turn, &ctx);
        part.map(|(_, text)| Bytes::from(text))
            .map_err(|error| std::io::Error::other(format!("{error:#}")))
    });
    Body::from_stream(text).into_response()
}

fn failed(error: &anyhow::Error) -> Response {
    let full = error
        .downcast_ref::<DataFusionError>()
        .is_some_and(|e| matches!(e.find_root(), DataFusionError::ResourcesExhausted(_)));
    let status = match full {
        true => StatusCode::SERVICE_UNAVAILABLE,
        false => StatusCode::BAD_REQUEST,
    };
    refuse(status, &format!("{error:#}"))
}

fn refuse(status: StatusCode, message: &str) -> Response {
    (status, format!("{message}\n")).into_response()
}
