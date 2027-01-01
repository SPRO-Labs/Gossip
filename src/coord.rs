use super::*;
use axum::extract::Path;

pub fn routes() -> Router<App> {
    Router::new()
        .route("/v1/leases/{resource}/{action}", post(handle))
        .route("/v1/context", get(bundle))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Lease {
    project: String,
    ttl_seconds: Option<i32>,
    token: Option<i64>,
}
async fn handle(
    State(app): State<App>,
    Extension(a): Extension<Agent>,
    Path((resource, action)): Path<(String, String)>,
    Json(input): Json<Lease>,
) -> Result<Json<Value>> {
    lease(&app, &a, &resource, &action, input).await.map(Json)
}
pub(super) async fn lease(
    app: &App,
    a: &Agent,
    resource: &str,
    action: &str,
    input: Lease,
) -> Result<Value> {
    a.scope(&input.project)?;
    a.grant("project")?;
    let ttl = input.ttl_seconds.unwrap_or(60);
    check(name(resource) && (1..=3600).contains(&ttl))?;
    let row:Option<Value>=match (action,input.token){
        ("acquire",None)=>sqlx::query_scalar("INSERT INTO leases AS l(project,owner,resource,expires_at)
            VALUES ($1,$2,$3,clock_timestamp()+$4::int*interval '1 second')
            ON CONFLICT(project,resource) DO UPDATE SET owner=excluded.owner,token=excluded.token,expires_at=excluded.expires_at
            WHERE l.expires_at<=clock_timestamp() RETURNING to_jsonb(l)")
            .bind(&a.project).bind(&a.agent).bind(resource).bind(ttl).fetch_optional(&app.db).await?,
        ("renew"|"release",Some(token))=>sqlx::query_scalar("UPDATE leases AS l SET expires_at=clock_timestamp()+$4::int*interval '1 second'
            WHERE project=$1 AND owner=$2 AND resource=$3 AND token=$5 AND expires_at>clock_timestamp() RETURNING to_jsonb(l)")
            .bind(&a.project).bind(&a.agent).bind(resource).bind(if action=="renew"{ttl}else{0}).bind(token).fetch_optional(&app.db).await?,
        _=>return Err(Error(StatusCode::BAD_REQUEST))
    };
    row.ok_or(Error(StatusCode::CONFLICT))
}
async fn bundle(
    State(app): State<App>,
    Extension(a): Extension<Agent>,
    Query(q): Query<memory::Search>,
) -> Result<Json<Value>> {
    context(&app, &a, q).await.map(Json)
}
pub(super) async fn context(app: &App, a: &Agent, mut q: memory::Search) -> Result<Value> {
    q.limit = Some(q.limit.unwrap_or(5).min(5));
    let memories = memory::recall(app, a, q).await?;
    let agents = roster(
        app,
        a,
        Scope {
            project: a.project.clone(),
        },
    )
    .await?;
    let recent:Vec<Value>=sqlx::query_scalar("SELECT event FROM envelopes WHERE project=$1 AND channel='project' AND capability IS NULL ORDER BY seq DESC LIMIT 5")
        .bind(&a.project).fetch_all(&app.db).await?;
    Ok(json!({"agents":agents,"memories":memories,"recent":recent,"untrusted":true}))
}
