use super::*;
use axum::extract::Path;

pub fn routes() -> Router<App> {
    Router::new()
        .route("/v1/memories", get(search).post(create))
        .route("/v1/memories/{id}", get(fetch).patch(change))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Memory {
    project: String,
    kind: String,
    text: String,
    #[serde(default)]
    refs: Vec<events::Ref>,
    ttl_seconds: Option<i32>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Search {
    pub project: String,
    #[serde(default)]
    pub q: String,
    #[serde(rename = "ref")]
    pub reference: Option<String>,
    pub limit: Option<i64>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Patch {
    pub project: String,
    pub expire: Option<bool>,
    pub superseded_by: Option<i64>,
}
async fn create(
    State(app): State<App>,
    Extension(a): Extension<Agent>,
    Json(m): Json<Memory>,
) -> Result<Json<Value>> {
    remember(&app, &a, m).await.map(Json)
}
pub(super) async fn remember(app: &App, a: &Agent, m: Memory) -> Result<Value> {
    a.scope(&m.project)?;
    a.grant("project")?;
    events::refs(&m.refs)?;
    check(
        name(&m.kind)
            && !m.text.trim().is_empty()
            && m.text.len() <= 32768
            && m.ttl_seconds.is_none_or(|t| (1..=31536000).contains(&t)),
    )?;
    let id:i64=sqlx::query_scalar("INSERT INTO memories(project,author,kind,content,refs,expires_at) VALUES($1,$2,$3,$4,$5,now()+$6::int*interval '1 second') RETURNING id")
        .bind(&a.project).bind(&a.agent).bind(m.kind).bind(m.text).bind(json!(m.refs)).bind(m.ttl_seconds).fetch_one(&app.db).await?;
    Ok(json!({"id":id,"author":a.agent,"verification":"unverified"}))
}
async fn fetch(
    State(app): State<App>,
    Extension(a): Extension<Agent>,
    Path(id): Path<i64>,
) -> Result<Json<Value>> {
    a.grant("project")?;
    sqlx::query_scalar("SELECT item FROM active_memory WHERE project=$1 AND id=$2")
        .bind(&a.project)
        .bind(id)
        .fetch_optional(&app.db)
        .await?
        .map(Json)
        .ok_or(Error(StatusCode::NOT_FOUND))
}
async fn change(
    State(app): State<App>,
    Extension(a): Extension<Agent>,
    Path(id): Path<i64>,
    Json(p): Json<Patch>,
) -> Result<Json<Value>> {
    patch(&app, &a, id, p).await.map(Json)
}
pub(super) async fn patch(app: &App, a: &Agent, id: i64, p: Patch) -> Result<Value> {
    a.scope(&p.project)?;
    a.grant("project")?;
    check((p.expire == Some(true)) ^ p.superseded_by.is_some())?;
    let result=sqlx::query("UPDATE memories SET expires_at=now(),superseded_by=$4,embedding=NULL
        WHERE project=$1 AND author=$2 AND id=$3 AND (expires_at IS NULL OR expires_at>now())
          AND ($4::bigint IS NULL OR ($4>$3 AND EXISTS(SELECT FROM active_memory WHERE project=$1 AND id=$4)))")
        .bind(&a.project).bind(&a.agent).bind(id).bind(p.superseded_by).execute(&app.db).await?;
    ensure(result.rows_affected() == 1, StatusCode::NOT_FOUND)?;
    Ok(json!({"id":id,"expired":true,"superseded_by":p.superseded_by}))
}
async fn search(
    State(app): State<App>,
    Extension(a): Extension<Agent>,
    Query(q): Query<Search>,
) -> Result<Json<Value>> {
    recall(&app, &a, q).await.map(Json)
}
pub(super) async fn recall(app: &App, a: &Agent, q: Search) -> Result<Value> {
    a.scope(&q.project)?;
    a.grant("project")?;
    let limit = q.limit.unwrap_or(10);
    check(
        (1..=50).contains(&limit)
            && q.q.len() <= 512
            && q.reference.as_ref().is_none_or(|s| s.len() <= 1024),
    )?;
    let hits: Vec<Value> = sqlx::query_scalar(
        "SELECT item FROM active_memory,plainto_tsquery('simple',$2) AS query
        WHERE project=$1 AND ($2='' OR terms @@ query)
        AND ($3::text IS NULL OR refs @> jsonb_build_array(jsonb_build_object('url',$3::text)))
        ORDER BY ts_rank_cd(terms,query) DESC,id DESC LIMIT $4",
    )
    .bind(&a.project)
    .bind(&q.q)
    .bind(&q.reference)
    .bind(limit)
    .fetch_all(&app.db)
    .await?;
    let semantic = if let Some(v) = &app.vector
        && !q.q.is_empty()
    {
        v.search(&app.db, &a.project, q.reference.as_deref(), &q.q, limit)
            .await
    } else {
        None
    };
    let mode = if semantic.as_ref().is_some_and(|v| !v.is_empty()) {
        "hybrid"
    } else {
        "lexical"
    };
    let mut results = Vec::new();
    let semantic = semantic.unwrap_or_default();
    for i in 0..hits.len().max(semantic.len()) {
        for item in [hits.get(i), semantic.get(i)].into_iter().flatten() {
            if !results.iter().any(|v: &Value| v["id"] == item["id"]) {
                results.push(item.clone());
            }
        }
    }
    results.truncate(limit as usize);
    Ok(json!({"mode":mode,"results":results}))
}
