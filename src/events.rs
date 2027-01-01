use super::*;
use axum::extract::{
    WebSocketUpgrade,
    ws::{Message, WebSocket},
};
use serde::Serialize;
use std::{
    collections::HashMap,
    sync::{Mutex, Weak},
    time::Duration,
};
use tokio::{
    sync::{OnceCell, Semaphore, broadcast},
    time::{interval, timeout},
};

pub fn routes() -> Router<App> {
    Router::new()
        .route("/v1/events", get(history).post(send))
        .route("/v1/stream", get(upgrade))
}

// Durable notifications are hints. Every catch-up reads the ordered log.
struct Feed {
    changes: watch::Sender<()>,
    transient: broadcast::Sender<Arc<Value>>,
    pending: Mutex<Checks>,
}

const MAX_SOCKETS: usize = 1024;
type Identities = HashMap<Vec<u8>, Agent>;

#[derive(Default)]
struct Checks {
    hashes: Vec<Vec<u8>>,
    result: Arc<OnceCell<Result<Identities>>>,
}

impl Feed {
    // Collect only sockets already waiting to deliver. Seal the batch before
    // querying so a later event can never join an in-flight or cached decision.
    async fn authorize_delivery(
        &self,
        db: &PgPool,
        a: &Agent,
        selection: &Selection,
    ) -> Result<()> {
        let batch = {
            let mut pending = self.pending.lock().unwrap();
            // Drop abandoned registrations if all waiters were cancelled
            // before the batch could be sealed.
            if Arc::strong_count(&pending.result) == 1 {
                pending.hashes.clear();
            }
            ensure(
                pending.hashes.len() < MAX_SOCKETS,
                StatusCode::SERVICE_UNAVAILABLE,
            )?;
            pending.hashes.push(a.token_hash.clone());
            pending.result.clone()
        };
        let agents = batch
            .get_or_init(|| async {
                tokio::task::yield_now().await;
                let hashes = {
                    let mut pending = self.pending.lock().unwrap();
                    // If the original query was cancelled, fail its waiters closed.
                    ensure(
                        Arc::ptr_eq(&batch, &pending.result),
                        StatusCode::SERVICE_UNAVAILABLE,
                    )?;
                    std::mem::take(&mut *pending).hashes
                };
                let rows = sqlx::query_as::<_, Agent>(
                    "SELECT project,agent,channels,token_hash,capabilities FROM agents
                     WHERE project=$1 AND token_hash=ANY($2) AND NOT revoked",
                )
                .bind(&a.project)
                .bind(hashes)
                .fetch_all(db)
                .await?;
                Ok(rows
                    .into_iter()
                    .map(|row| (row.token_hash.clone(), row))
                    .collect())
            })
            .await
            .as_ref()
            .map_err(|e| Error(e.0))?;
        let now = agents
            .get(&a.token_hash)
            .ok_or(Error(StatusCode::UNAUTHORIZED))?;
        validate_identity(a, now)?;
        selection.check_capability(now)
    }
}

pub(super) struct Hub {
    feeds: Mutex<HashMap<String, Weak<Feed>>>,
    slots: Arc<Semaphore>,
}
impl Default for Hub {
    fn default() -> Self {
        Self {
            feeds: Mutex::default(),
            slots: Arc::new(Semaphore::new(MAX_SOCKETS)),
        }
    }
}
impl Hub {
    pub(super) fn queued(&self) -> usize {
        self.feeds
            .lock()
            .unwrap()
            .values()
            .filter_map(Weak::upgrade)
            .map(|feed| feed.transient.len())
            .sum()
    }
    fn feed(&self, project: &str) -> Arc<Feed> {
        let mut feeds = self.feeds.lock().unwrap();
        if let Some(f) = feeds.get(project).and_then(Weak::upgrade) {
            return f;
        }
        feeds.retain(|_, f| f.strong_count() > 0);
        let feed = Arc::new(Feed {
            changes: watch::channel(()).0,
            transient: broadcast::channel(64).0,
            pending: Mutex::default(),
        });
        feeds.insert(project.into(), Arc::downgrade(&feed));
        feed
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Ref {
    kind: String,
    pub url: String,
}
pub(super) fn refs(items: &[Ref]) -> Result<()> {
    check(
        items.len() <= 10
            && items.iter().all(|r| {
                name(&r.kind)
                    && r.url.len() <= 1024
                    && r.url.starts_with("https://")
                    && !r.url.chars().any(char::is_control)
            }),
    )
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Publish {
    project: String,
    channel: String,
    kind: String,
    capability: Option<String>,
    body: Value,
    #[serde(default)]
    refs: Vec<Ref>,
    #[serde(default = "yes")]
    durable: bool,
    #[serde(default)]
    idempotency_key: Option<String>,
}
fn yes() -> bool {
    true
}

fn readable(a: &Agent) -> Vec<String> {
    a.channels
        .iter()
        .map(|c| {
            if c == "direct" {
                format!("dm:{}", a.agent)
            } else {
                c.clone()
            }
        })
        .collect()
}
fn allowed(a: &Agent, channels: &[String]) -> Result<()> {
    check(!channels.is_empty() && channels.len() <= 32)?;
    let grants = readable(a);
    ensure(
        channels.iter().all(|c| grants.contains(c)),
        StatusCode::FORBIDDEN,
    )
}
async fn send(
    State(app): State<App>,
    Extension(a): Extension<Agent>,
    h: HeaderMap,
    Json(mut p): Json<Publish>,
) -> Result<Json<Value>> {
    if let Some(k) = h.get("idempotency-key") {
        check(p.idempotency_key.is_none())?;
        p.idempotency_key = Some(
            k.to_str()
                .map_err(|_| Error(StatusCode::BAD_REQUEST))?
                .into(),
        );
    }
    publish(&app, &a, p).await.map(Json)
}
pub(super) async fn publish(app: &App, a: &Agent, p: Publish) -> Result<Value> {
    let start = std::time::Instant::now();
    a.scope(&p.project)?;
    if let Some(to) = p.channel.strip_prefix("dm:") {
        check(name(to))?;
        a.grant("direct")?;
        let exists:bool=sqlx::query_scalar("SELECT EXISTS(SELECT FROM agents WHERE project=$1 AND agent=$2 AND NOT revoked AND 'direct'=ANY(channels))")
            .bind(&a.project).bind(to).fetch_one(&app.db).await?;
        ensure(exists, StatusCode::FORBIDDEN)?;
    } else {
        check(name(&p.channel) && p.channel != "direct")?;
        a.grant(&p.channel)?;
    }
    refs(&p.refs)?;
    check(name(&p.kind) && p.body.is_object() && p.body.to_string().len() <= 16384)?;
    let mut payload = json!({"kind":p.kind,"body":p.body,"refs":p.refs});
    if let Some(capability) = p.capability {
        check(name(&capability))?;
        payload["capability"] = json!(capability);
    }
    let feed = app.hub.feed(&a.project);
    if !p.durable {
        check(p.idempotency_key.is_none())?;
        let mut event = payload;
        event["v"] = json!(1);
        event["sender"] = json!(a.agent);
        event["project"] = json!(a.project);
        event["channel"] = json!(p.channel);
        event["untrusted"] = json!(true);
        let _ = feed.transient.send(Arc::new(event));
        return Ok(json!({"durable":false}));
    }
    let key = p.idempotency_key.ok_or(Error(StatusCode::BAD_REQUEST))?;
    check((1..=128).contains(&key.len()) && key.bytes().all(|b| b.is_ascii_graphic()))?;
    let mut tx = app.db.begin().await?;
    // Sequence allocation alone doesn't imply commit order. Lock before allocating.
    sqlx::query("SELECT FROM projects WHERE project=$1 FOR UPDATE")
        .bind(&a.project)
        .fetch_one(&mut *tx)
        .await?;
    let seq=sqlx::query_scalar::<_,i64>("INSERT INTO events(project,sender,channel,idem,payload) VALUES($1,$2,$3,$4,$5) ON CONFLICT(project,sender,idem) DO NOTHING RETURNING seq")
        .bind(&a.project).bind(&a.agent).bind(&p.channel).bind(&key).bind(&payload).fetch_optional(&mut *tx).await?;
    let id = if let Some(seq) = seq {
        sqlx::query("UPDATE projects SET head=$2 WHERE project=$1")
            .bind(&a.project)
            .bind(seq)
            .execute(&mut *tx)
            .await?;
        seq
    } else {
        sqlx::query_scalar("SELECT seq FROM events WHERE project=$1 AND sender=$2 AND channel=$3 AND idem=$4 AND payload=$5")
            .bind(&a.project).bind(&a.agent).bind(&p.channel).bind(key).bind(payload).fetch_optional(&mut *tx).await?.ok_or(Error(StatusCode::CONFLICT))?
    };
    tx.commit().await?;
    app.limits.commit(start, seq.is_some());
    feed.changes.send_replace(());
    Ok(json!({"durable":true,"seq":id,"id":id.to_string()}))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Inbox {
    pub project: String,
    #[serde(default)]
    pub after: i64,
    pub limit: Option<i64>,
    pub channel: Option<String>,
    kind: Option<String>,
    capability: Option<String>,
}

#[derive(Default)]
struct Selection {
    channels: Vec<String>,
    kind: Option<String>,
    capability: Option<String>,
}
impl Selection {
    fn new(
        a: &Agent,
        mut channels: Vec<String>,
        kind: Option<String>,
        capability: Option<String>,
    ) -> Result<Self> {
        allowed(a, &channels)?;
        check(kind.as_deref().is_none_or(name) && capability.as_deref().is_none_or(name))?;
        channels.sort();
        channels.dedup();
        let selection = Self {
            channels,
            kind,
            capability,
        };
        selection.check_capability(a)?;
        Ok(selection)
    }
    fn check_capability(&self, a: &Agent) -> Result<()> {
        ensure(
            self.capability
                .as_ref()
                .is_none_or(|c| a.capabilities.contains(c)),
            StatusCode::FORBIDDEN,
        )
    }
    fn matches(&self, event: &Value) -> bool {
        self.channels.iter().any(|c| event["channel"] == *c)
            && self.kind.as_ref().is_none_or(|k| event["kind"] == *k)
            && self.capability.as_deref() == event["capability"].as_str()
    }
    async fn saved_cursor(&self, db: &PgPool, a: &Agent) -> Result<i64> {
        Ok(sqlx::query_scalar(
            "SELECT cursor FROM offsets WHERE project=$1 AND agent=$2 AND channels=$3
                AND kind=coalesce($4,'') AND capability=coalesce($5,'')",
        )
        .bind(&a.project)
        .bind(&a.agent)
        .bind(&self.channels)
        .bind(&self.kind)
        .bind(&self.capability)
        .fetch_optional(db)
        .await?
        .unwrap_or(0))
    }
}

async fn history(
    State(app): State<App>,
    Extension(a): Extension<Agent>,
    Query(q): Query<Inbox>,
) -> Result<Json<Value>> {
    inbox(&app, &a, q).await.map(Json)
}
pub(super) async fn inbox(app: &App, a: &Agent, q: Inbox) -> Result<Value> {
    a.scope(&q.project)?;
    let channels = q.channel.map(|c| vec![c]).unwrap_or_else(|| readable(a));
    let selection = Selection::new(a, channels, q.kind, q.capability)?;
    validate_cursor(app, a, &selection, q.after).await?;
    Ok(Value::Array(
        page(app, a, &selection, q.after, q.limit.unwrap_or(50)).await?,
    ))
}
async fn validate_cursor(app: &App, a: &Agent, selection: &Selection, cursor: i64) -> Result<()> {
    if cursor == 0 {
        return Ok(());
    }
    let floor: i64 = sqlx::query_scalar("SELECT pruned_through FROM projects WHERE project=$1")
        .bind(&a.project)
        .fetch_one(&app.db)
        .await?;
    ensure(cursor > floor, StatusCode::GONE)?;
    let valid = sqlx::query_scalar(
        "SELECT EXISTS(SELECT FROM envelopes WHERE project=$1 AND channel=ANY($2) AND seq=$3
         AND ($4::text IS NULL OR kind=$4) AND capability IS NOT DISTINCT FROM $5)",
    )
    .bind(&a.project)
    .bind(&selection.channels)
    .bind(cursor)
    .bind(&selection.kind)
    .bind(&selection.capability)
    .fetch_one(&app.db)
    .await?;
    ensure(valid, StatusCode::FORBIDDEN)
}
async fn page(
    app: &App,
    a: &Agent,
    selection: &Selection,
    cursor: i64,
    limit: i64,
) -> Result<Vec<Value>> {
    check((1..=200).contains(&limit))?;
    // Read the retention floor and this page from the same snapshot. A live
    // stream can fall behind while the previous page is still being sent.
    let rows: Vec<(i64, Option<Value>)> = sqlx::query_as(
        "SELECT p.pruned_through, batch.event FROM projects p LEFT JOIN LATERAL (
            SELECT seq,event FROM envelopes WHERE project=p.project AND channel=ANY($2)
            AND seq>$3 AND ($5::text IS NULL OR kind=$5) AND capability IS NOT DISTINCT FROM $6
            ORDER BY seq LIMIT $4
        ) batch ON true WHERE p.project=$1 ORDER BY batch.seq",
    )
    .bind(&a.project)
    .bind(&selection.channels)
    .bind(cursor)
    .bind(limit)
    .bind(&selection.kind)
    .bind(&selection.capability)
    .fetch_all(&app.db)
    .await?;
    ensure(
        cursor == 0 || rows.first().is_some_and(|(floor, _)| cursor > *floor),
        StatusCode::GONE,
    )?;
    Ok(rows.into_iter().filter_map(|(_, event)| event).collect())
}

async fn acknowledge(app: &App, a: &Agent, selection: &Selection, seq: i64) -> Result<()> {
    validate_cursor(app, a, selection, seq).await?;
    // Never silently evict an offline consumer's last acknowledged position.
    // Serialize new channel sets for this principal to enforce the storage cap.
    let mut tx = app.db.begin().await?;
    sqlx::query("SELECT FROM agents WHERE project=$1 AND agent=$2 FOR UPDATE")
        .bind(&a.project)
        .bind(&a.agent)
        .fetch_one(&mut *tx)
        .await?;
    let result = sqlx::query(
        "INSERT INTO offsets(project,agent,channels,cursor,kind,capability)
         SELECT $1,$2,$3,$4,coalesce($5,''),coalesce($6,'') WHERE
            EXISTS(SELECT FROM offsets WHERE project=$1 AND agent=$2 AND channels=$3
                AND kind=coalesce($5,'') AND capability=coalesce($6,''))
            OR (SELECT count(*) FROM offsets WHERE project=$1 AND agent=$2)<128
         ON CONFLICT(project,agent,channels,kind,capability) DO UPDATE
         SET updated_at=now(),cursor=greatest(offsets.cursor,excluded.cursor)",
    )
    .bind(&a.project)
    .bind(&a.agent)
    .bind(&selection.channels)
    .bind(seq)
    .bind(&selection.kind)
    .bind(&selection.capability)
    .execute(&mut *tx)
    .await?;
    ensure(result.rows_affected() == 1, StatusCode::CONFLICT)?;
    tx.commit().await?;
    Ok(())
}

async fn deliver(app: &App, ws: &mut WebSocket, event: &Value) -> Result<()> {
    let start = std::time::Instant::now();
    let result = write(ws, json!({"type":"event","event":event})).await;
    app.limits.delivery(start, result.is_ok());
    result
}

async fn upgrade(
    State(app): State<App>,
    Extension(a): Extension<Agent>,
    ws: WebSocketUpgrade,
) -> Result<Response> {
    let slot = app
        .hub
        .slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| Error(StatusCode::TOO_MANY_REQUESTS))?;
    Ok(ws
        .max_message_size(81920)
        .max_frame_size(81920)
        .on_upgrade(move |mut socket| async move {
            let _slot = slot;
            if let Err(e) = session(&app, &a, &mut socket).await {
                let _ = write(&mut socket, json!({"type":"error","status":e.0.as_u16()})).await;
            }
        }))
}
async fn write(ws: &mut WebSocket, v: Value) -> Result<()> {
    ensure(
        matches!(
            timeout(
                Duration::from_secs(2),
                ws.send(Message::Text(v.to_string().into()))
            )
            .await,
            Ok(Ok(()))
        ),
        StatusCode::REQUEST_TIMEOUT,
    )
}
#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum Frame {
    Subscribe {
        project: String,
        channels: Vec<String>,
        cursor: Option<i64>,
        kind: Option<String>,
        capability: Option<String>,
    },
    Unsubscribe,
    Heartbeat,
    Publish {
        event: Publish,
    },
    Ack {
        seq: i64,
    },
}
async fn session(app: &App, a: &Agent, ws: &mut WebSocket) -> Result<()> {
    let mut stop = app.stop.subscribe();
    let feed = app.hub.feed(&a.project);
    let mut changes = feed.changes.subscribe();
    let mut rx: Option<broadcast::Receiver<Arc<Value>>> = None;
    let mut timer = interval(Duration::from_secs(5));
    let mut selection = Selection::default();
    let mut cursor = 0;
    let mut pending = false;
    while !*stop.borrow() {
        tokio::select! {
            _=stop.changed()=>break,
            _=timer.tick()=>{}
            _=changes.changed(),if !selection.channels.is_empty()=>{}
            item=async { rx.as_mut().unwrap().recv().await },if rx.is_some()=>{
                let Ok(v)=item else{
                    app.limits.lag.fetch_add(1,std::sync::atomic::Ordering::Relaxed);
                    write(ws,json!({"type":"lagged","reconnect":true,"cursor":cursor})).await?;
                    break
                };
                if selection.matches(&v){
                    feed.authorize_delivery(&app.db,a,&selection).await?;
                    deliver(app,ws,&v).await?;
                }
                continue
            }
            input=ws.recv()=>{
                let Some(Ok(frame))=input else{break};
                let text=match frame{
                    Message::Text(text)=>text,
                    Message::Ping(_)|Message::Pong(_)=>continue,
                    _=>break
                };
                app.limits.charge(a,true)?;
                let reader = current(app,a).await?;
                selection.check_capability(&reader)?;
                match serde_json::from_str(&text).map_err(|_|Error(StatusCode::BAD_REQUEST))?{
                    Frame::Subscribe{project,channels,cursor:from,kind,capability}=>{
                        a.scope(&project)?;
                        selection=Selection::new(&reader,channels,kind,capability)?;
                        cursor=match from{
                            Some(n)=>n,
                            None=>selection.saved_cursor(&app.db,a).await?,
                        };
                        validate_cursor(app,a,&selection,cursor).await?;
                        rx=Some(feed.transient.subscribe());

                        write(ws,json!({"type":"subscribed","cursor":cursor})).await?;
                    }
                    Frame::Unsubscribe=>{rx=None;selection=Selection::default();write(ws,json!({"type":"unsubscribed"})).await?;}
                    Frame::Heartbeat=>{
                        sqlx::query("UPDATE agents SET seen=now() WHERE project=$1 AND agent=$2").bind(&a.project).bind(&a.agent).execute(&app.db).await?;
                        write(ws,json!({"type":"pong"})).await?;
                    }
                    Frame::Publish{event}=>{
                        let receipt=publish(app,a,event).await?;
                        write(ws,json!({"type":"published","receipt":receipt})).await?;
                    }
                    Frame::Ack{seq}=>{
                        check(seq>0&&seq<=cursor&&!selection.channels.is_empty())?;
                        acknowledge(app,a,&selection,seq).await?;
                        write(ws,json!({"type":"acked","seq":seq})).await?;
                    }
                }
            }
            _=std::future::ready(()),if pending=>{}
        }
        let reader = current(app, a).await?;
        selection.check_capability(&reader)?;
        pending = false;
        if !selection.channels.is_empty() {
            let rows = page(app, a, &selection, cursor, 16).await?;
            pending = rows.len() == 16;
            for event in rows {
                deliver(app, ws, &event).await?;
                cursor = event["seq"].as_i64().unwrap();
            }
        }
    }
    Ok(())
}
pub(super) async fn current(app: &App, a: &Agent) -> Result<Agent> {
    let now = identify(app, &a.token_hash).await?;
    validate_identity(a, &now)?;
    Ok(now)
}
fn validate_identity(a: &Agent, now: &Agent) -> Result<()> {
    ensure(
        now.project == a.project && now.agent == a.agent && now.channels == a.channels,
        StatusCode::FORBIDDEN,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn stalled_reader_observes_lag_and_cannot_expand_ring() {
        let hub = Hub::default();
        let feed = hub.feed("example/project");
        let mut stalled = feed.transient.subscribe();
        for i in 0..1000 {
            feed.transient.send(Arc::new(json!(i))).unwrap();
        }
        assert_eq!(hub.queued(), 64);
        assert!(matches!(
            stalled.try_recv(),
            Err(broadcast::error::TryRecvError::Lagged(936))
        ));
    }
}
