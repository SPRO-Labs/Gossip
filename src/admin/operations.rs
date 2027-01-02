use super::lifecycle::{bad_request, operator, valid_project};
use super::*;

#[derive(Default, Clone, PartialEq, Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    pub read_limit: Option<u32>,
    pub write_limit: Option<u32>,
    pub pool_size: Option<u32>,
    pub retention_days: Option<i32>,
    pub embeddings: Option<bool>,
    pub model: Option<String>,
    pub dimensions: Option<i32>,
}

impl Settings {
    fn valid(&self) -> bool {
        self.read_limit.is_none_or(|n| (1..=60).contains(&n))
            && self.write_limit.is_none_or(|n| (1..=20).contains(&n))
            && self.pool_size.is_none_or(|n| (2..=64).contains(&n))
            && self.retention_days.is_none_or(|n| (1..=36500).contains(&n))
            && self.model.as_ref().is_none_or(|s| {
                (1..=128).contains(&s.len())
                    && s.bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"._-/:".contains(&b))
            })
            && self.dimensions.is_none_or(|n| (1..=4096).contains(&n))
    }
}

pub async fn load(db: &PgPool) -> std::result::Result<Settings, &'static str> {
    let value: Option<Value> = sqlx::query_scalar("SELECT config FROM admin_settings")
        .fetch_optional(db)
        .await
        .map_err(|_| "load operator settings")?;
    let settings: Settings = serde_json::from_value(value.unwrap_or_else(|| json!({})))
        .map_err(|_| "invalid operator settings")?;
    if !settings.valid() {
        return Err("invalid operator settings");
    }
    Ok(settings)
}

pub(super) fn routes() -> Router<Portal> {
    Router::new()
        .route("/admin/api/settings", get(settings).post(save))
        .route("/admin/api/inspect", get(inspect))
        .route("/admin/api/health", get(health))
}

async fn settings(State(portal): State<Portal>, headers: HeaderMap) -> AdminResult<Json<Value>> {
    let mut tx = operator(&portal, &headers).await?;
    let pending: Option<Value> = sqlx::query_scalar("SELECT config FROM admin_settings")
        .fetch_optional(&mut *tx)
        .await?;
    tx.commit().await?;
    let pending = pending.unwrap_or_else(|| json!(Settings::default()));
    Ok(Json(json!({"saved":pending, "active":portal.settings,
        "restart_required":pending != json!(portal.settings),
        "connections":{"pool_size":portal.db.options().get_max_connections(),
                       "database_url":"operator-managed", "embedding_endpoint":"operator-managed",
                       "listeners":"operator-managed"}})))
}

async fn save(
    State(portal): State<Portal>,
    headers: HeaderMap,
    Json(input): Json<Settings>,
) -> AdminResult<Json<Value>> {
    let mut tx = operator(&portal, &headers).await?;
    if !input.valid() {
        return Err(bad_request());
    }
    sqlx::query(
        "INSERT INTO admin_settings(config) VALUES($1)
        ON CONFLICT (id) DO UPDATE SET config=excluded.config",
    )
    .bind(json!(input))
    .execute(&mut *tx)
    .await?;
    sqlx::query("INSERT INTO admin_audit(action) VALUES('settings_saved')")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(Json(json!({"restart_required": input != portal.settings})))
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum View {
    Messages,
    Memory,
    Handoffs,
    Leases,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Inspection {
    project: String,
    view: View,
    cursor: Option<i64>,
    after: Option<String>,
    q: Option<String>,
}

async fn inspect(
    State(portal): State<Portal>,
    headers: HeaderMap,
    Query(q): Query<Inspection>,
) -> AdminResult<Json<Value>> {
    let mut tx = operator(&portal, &headers).await?;
    if !valid_project(&q.project)
        || q.cursor.is_some_and(|n| n < 0)
        || q.q
            .as_ref()
            .is_some_and(|v| v.len() > 256 || v.chars().any(char::is_control))
        || q.after.as_ref().is_some_and(|v| !name(v))
    {
        return Err(bad_request());
    }
    let mut rows: Vec<Value> = match q.view {
        View::Messages => sqlx::query_scalar(
            "SELECT event FROM envelopes WHERE project=$1 AND seq>$2 ORDER BY seq LIMIT 51",
        ).bind(q.project).bind(q.cursor.unwrap_or(0)).fetch_all(&mut *tx).await?,
        View::Memory | View::Handoffs => sqlx::query_scalar(
            "SELECT item || jsonb_build_object('id',id::text) FROM active_memory WHERE project=$1 AND id>$2
             AND (NOT $3 OR kind='handoff') AND ($4='' OR terms @@ websearch_to_tsquery('simple',$4))
             ORDER BY id LIMIT 51",
        ).bind(q.project).bind(q.cursor.unwrap_or(0)).bind(matches!(q.view,View::Handoffs))
            .bind(q.q.unwrap_or_default()).fetch_all(&mut *tx).await?,
        View::Leases => sqlx::query_scalar(
            "SELECT jsonb_build_object('resource',resource,'owner',owner,'expires_at',expires_at)
             FROM leases WHERE project=$1 AND resource>$2 AND expires_at>now() ORDER BY resource LIMIT 51",
        ).bind(q.project).bind(q.after.unwrap_or_default()).fetch_all(&mut *tx).await?,
    };
    tx.commit().await?;
    let more = rows.len() > 50;
    rows.truncate(50);
    let next = rows.last().map(|row| match q.view {
        View::Messages => row["id"].clone(),
        View::Memory | View::Handoffs => row["id"].clone(),
        View::Leases => row["resource"].clone(),
    });
    Ok(Json(json!({"items":rows,"next":next,"more":more})))
}

async fn health(State(portal): State<Portal>, headers: HeaderMap) -> AdminResult<Json<Value>> {
    let mut tx = operator(&portal, &headers).await?;
    let ready: bool = sqlx::query_scalar("SELECT to_regtype('vector') IS NOT NULL AND current_setting('fsync')='on' AND current_setting('synchronous_commit')='on'")
        .fetch_one(&mut *tx).await?;
    tx.commit().await?;
    Ok(Json(
        json!({"ready":ready,"process":crate::ops::process_metrics(&portal.app)}),
    ))
}
