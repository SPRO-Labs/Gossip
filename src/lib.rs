mod coord;
mod events;
mod mcp;
mod memory;
pub mod vector;
use axum::{
    Extension, Json, Router,
    extract::{DefaultBodyLimit, Query, Request, State},
    http::{HeaderMap, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use std::sync::Arc;
use tokio::sync::watch;

#[derive(Clone)]
pub struct App {
    pub db: PgPool,
    pub vector: Option<Arc<vector::Connector>>,
    hub: Arc<events::Hub>,
    pub stop: watch::Sender<bool>,
}
impl App {
    pub fn new(db: PgPool) -> Self {
        Self {
            db,
            vector: None,
            hub: Arc::default(),
            stop: watch::channel(false).0,
        }
    }
}
#[derive(Clone, sqlx::FromRow)]
struct Agent {
    project: String,
    agent: String,
    channels: Vec<String>,
    token_hash: Vec<u8>,
}
impl Agent {
    fn scope(&self, project: &str) -> Result<()> {
        ensure(self.project == project, StatusCode::FORBIDDEN)
    }
    fn grant(&self, channel: &str) -> Result<()> {
        ensure(
            self.channels.iter().any(|c| c == channel),
            StatusCode::FORBIDDEN,
        )
    }
}
#[derive(Debug)]
struct Error(StatusCode);
type Result<T> = std::result::Result<T, Error>;
impl IntoResponse for Error {
    fn into_response(self) -> Response {
        (self.0, Json(json!({"error":self.0.canonical_reason()}))).into_response()
    }
}
impl From<sqlx::Error> for Error {
    fn from(_: sqlx::Error) -> Self {
        tracing::warn!("database operation failed");
        Error(StatusCode::SERVICE_UNAVAILABLE)
    }
}
fn ensure(valid: bool, status: StatusCode) -> Result<()> {
    if valid { Ok(()) } else { Err(Error(status)) }
}
fn check(valid: bool) -> Result<()> {
    ensure(valid, StatusCode::BAD_REQUEST)
}
fn name(s: &str) -> bool {
    (1..=64).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}
fn digest(headers: &HeaderMap) -> Result<Vec<u8>> {
    let token = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .filter(|s| (32..=256).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_graphic()))
        .ok_or(Error(StatusCode::UNAUTHORIZED))?;
    Ok(Sha256::digest(token).to_vec())
}
async fn identify(app: &App, hash: &[u8]) -> Result<Agent> {
    sqlx::query_as(
        "SELECT project,agent,channels,token_hash FROM agents WHERE token_hash=$1 AND NOT revoked",
    )
    .bind(hash)
    .fetch_optional(&app.db)
    .await?
    .ok_or(Error(StatusCode::UNAUTHORIZED))
}
async fn auth(State(app): State<App>, mut req: Request, next: Next) -> Result<Response> {
    ensure(!req.headers().contains_key("origin"), StatusCode::FORBIDDEN)?;
    let agent = identify(&app, &digest(req.headers())?).await?;
    req.extensions_mut().insert(agent);
    Ok(next.run(req).await)
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Join {
    project: String,
    #[serde(default)]
    capabilities: Vec<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Scope {
    project: String,
}
async fn join(app: &App, a: &Agent, j: Join) -> Result<Value> {
    a.scope(&j.project)?;
    check(j.capabilities.len() <= 32 && j.capabilities.iter().all(|s| name(s)))?;
    sqlx::query("UPDATE agents SET seen=now(),capabilities=$3 WHERE project=$1 AND agent=$2")
        .bind(&a.project)
        .bind(&a.agent)
        .bind(j.capabilities)
        .execute(&app.db)
        .await?;
    Ok(json!({"project":a.project,"agent":a.agent,"channels":a.channels}))
}
async fn roster(app: &App, a: &Agent, q: Scope) -> Result<Value> {
    a.scope(&q.project)?;
    a.grant("project")?;
    let rows:Vec<Value>=sqlx::query_scalar("SELECT jsonb_build_object('agent',agent,'capabilities',capabilities,'online',seen>now()-interval '60 seconds') FROM agents WHERE project=$1 AND NOT revoked AND seen IS NOT NULL AND 'project'=ANY(channels) ORDER BY seen DESC LIMIT 100")
        .bind(&a.project).fetch_all(&app.db).await?;
    Ok(json!(rows))
}
pub fn routes(app: &App) -> Router<App> {
    Router::new().route("/v1/agents/join",post(|State(s):State<App>,Extension(a):Extension<Agent>,Json(j):Json<Join>| async move{join(&s,&a,j).await.map(Json)}))
        .route("/v1/agents",get(|State(s):State<App>,Extension(a):Extension<Agent>,Query(q):Query<Scope>| async move{roster(&s,&a,q).await.map(Json)}))
        .merge(events::routes())
        .merge(memory::routes())
        .merge(coord::routes()).merge(mcp::routes())
        .layer(DefaultBodyLimit::max(80*1024))
        .layer(middleware::from_fn_with_state(app.clone(),auth))
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn identifiers() {
        assert!(name("agent-1"));
        for s in ["", "a/b", "a b", "dm:agent"] {
            assert!(!name(s))
        }
    }
    #[test]
    fn bearer_required() {
        for s in ["", "Basic x", "Bearer short"] {
            let mut h = HeaderMap::new();
            h.insert("authorization", s.parse().unwrap());
            assert!(digest(&h).is_err())
        }
    }
}
