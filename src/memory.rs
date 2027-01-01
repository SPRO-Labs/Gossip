use super::*;
use axum::extract::Path;

pub fn routes() -> Router<App> {
    Router::new()
        .route("/v1/memories", get(search).post(create))
        .route("/v1/memories/{id}", get(fetch).patch(change))
        .route("/v1/memories/{id}/status", get(status))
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
    conflicts_with: Option<i64>,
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
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO memories(project,author,kind,content,refs,expires_at,conflicts_with)
         SELECT $1,$2,$3,$4,$5,now()+$6::int*interval '1 second',$7
         WHERE $7::bigint IS NULL OR EXISTS (
            SELECT FROM active_memory WHERE project=$1 AND id=$7 FOR SHARE)
         RETURNING id",
    )
    .bind(&a.project)
    .bind(&a.agent)
    .bind(m.kind)
    .bind(m.text)
    .bind(json!(m.refs))
    .bind(m.ttl_seconds)
    .bind(m.conflicts_with)
    .fetch_optional(&app.db)
    .await?
    .ok_or(Error(StatusCode::NOT_FOUND))?;
    Ok(
        json!({"id":id,"author":a.agent,"verification":"unverified","untrusted":true,
        "conflict":m.conflicts_with.is_some(),"superseded":false}),
    )
}
async fn status(
    State(app): State<App>,
    Extension(a): Extension<Agent>,
    Path(id): Path<i64>,
) -> Result<Json<Value>> {
    a.grant("project")?;
    sqlx::query_scalar(
        "SELECT item - ARRAY['text','refs'] FROM active_memory WHERE project=$1 AND id=$2
         UNION ALL
         SELECT jsonb_build_object('id',r.old_id,'project',r.project,'author',r.author,
            'superseded',true,'superseded_by',r.replacement,'verification','unverified','untrusted',true)
         FROM memory_replacements r JOIN active_memory m ON m.project=r.project AND m.id=r.replacement
         WHERE r.project=$1 AND r.old_id=$2",
    )
    .bind(&a.project).bind(id).fetch_optional(&app.db).await?
    .map(Json).ok_or(Error(StatusCode::NOT_FOUND))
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
    let changed: bool = sqlx::query_scalar(
        "WITH retired AS (
            UPDATE memories SET expires_at=now(),superseded_by=$4,embedding=NULL
            WHERE project=$1 AND author=$2 AND id=$3 AND (expires_at IS NULL OR expires_at>now())
              AND ($4::bigint IS NULL OR ($4>$3 AND EXISTS(
                  SELECT FROM active_memory WHERE project=$1 AND id=$4 FOR SHARE)))
            RETURNING project,id,author,superseded_by
         ), recorded AS (
            INSERT INTO memory_replacements
            SELECT project,id,author,superseded_by FROM retired WHERE superseded_by IS NOT NULL
         ) SELECT EXISTS(SELECT FROM retired)",
    )
    .bind(&a.project)
    .bind(&a.agent)
    .bind(id)
    .bind(p.superseded_by)
    .fetch_one(&app.db)
    .await?;
    ensure(changed, StatusCode::NOT_FOUND)?;
    Ok(
        json!({"id":id,"expired":true,"superseded":p.superseded_by.is_some(),"superseded_by":p.superseded_by}),
    )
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
    // Retrieve enough candidates for agreement between the two lists to
    // influence even a one-result hybrid query. Never exceed the API cap.
    let hybrid = app.vector.is_some() && !q.q.is_empty();
    let candidates = if hybrid { limit.max(10) } else { limit };
    // Separate browsing from full-text lookup so even a generic prepared
    // plan can use the GIN predicate and browsing needs no rank or sort.
    let hits: Vec<Value> = if q.q.is_empty() {
        sqlx::query_scalar(
            "SELECT item FROM active_memory WHERE project=$1
             AND ($2::text IS NULL OR refs @> jsonb_build_array(jsonb_build_object('url',$2::text)))
             ORDER BY id DESC LIMIT $3",
        )
        .bind(&a.project)
        .bind(&q.reference)
        .bind(limit)
        .fetch_all(&app.db)
        .await?
    } else {
        sqlx::query_scalar(
            "SELECT item FROM active_memory,plainto_tsquery('simple',$2) AS query
            WHERE project=$1 AND terms @@ query
            AND ($3::text IS NULL OR refs @> jsonb_build_array(jsonb_build_object('url',$3::text)))
            ORDER BY ts_rank_cd(terms,query,32)
                + CASE WHEN numnode(query)>1 AND terms @@ phraseto_tsquery('simple',$2) THEN 0.08 ELSE 0 END
                + 0.04 / (1 + greatest(0,date_part('epoch',now()-created_at)) / 2592000) DESC,
                id DESC LIMIT $4",
        )
        .bind(&a.project)
        .bind(&q.q)
        .bind(&q.reference)
        .bind(candidates)
        .fetch_all(&app.db)
        .await?
    };
    let semantic = if let Some(v) = &app.vector
        && !q.q.is_empty()
    {
        v.search(
            &app.db,
            &a.project,
            q.reference.as_deref(),
            &q.q,
            candidates,
        )
        .await
    } else {
        None
    };
    let (mode, mut results) = match semantic {
        Some(nearest) if !nearest.is_empty() => ("hybrid", fuse(hits, nearest)),
        _ => ("lexical", hits),
    };
    results.truncate(limit as usize);
    Ok(json!({"mode":mode,"results":results}))
}

// Reciprocal rank fusion avoids comparing cosine distances to lexical scores.
// Stable sorting favors the lexical list on exact ties. Each list has <= 50 hits.
fn fuse(lexical: Vec<Value>, semantic: Vec<Value>) -> Vec<Value> {
    let mut scores: Vec<(Value, f64)> = Vec::new();
    for list in [lexical, semantic] {
        for (rank, item) in list.into_iter().enumerate() {
            let weight = 1.0 / (10.0 + (rank + 1) as f64);
            if let Some((_, score)) = scores.iter_mut().find(|(v, _)| v["id"] == item["id"]) {
                *score += weight;
            } else {
                scores.push((item, weight));
            }
        }
    }
    scores.sort_by(|a, b| b.1.total_cmp(&a.1));
    scores.into_iter().map(|(item, _)| item).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn agreement_promotes_once_and_lexical_breaks_ties() {
        let row = |id: i32| json!({"id":id,"verification":"unverified"});
        assert_eq!(
            fuse(vec![row(1), row(2)], vec![row(3), row(2)]),
            [row(2), row(1), row(3)]
        );
    }
}
