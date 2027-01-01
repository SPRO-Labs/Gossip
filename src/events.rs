use super::*;
use axum::extract::{
    WebSocketUpgrade,
    ws::{Message, WebSocket},
};
use serde::Serialize;
use sqlx::Connection;
use std::{
    collections::HashMap,
    sync::{Mutex, Weak},
    time::{Duration, Instant},
};
use tokio::{
    sync::{OnceCell, Semaphore, broadcast},
    time::{interval, timeout},
};

pub fn routes() -> Router<App> {
    Router::new()
        .route("/v1/events", get(history).post(send))
        .route("/v1/stream", get(upgrade))
        .route("/v1/events/forward", post(forward_http))
}

// Durable notifications are hints. Every catch-up reads the ordered log.
struct Feed {
    writers: Semaphore,
    changes: watch::Sender<()>,
    transient: broadcast::Sender<Arc<Transient>>,
    pending: Mutex<Checks>,
}

// Encode once per publish. Only the routing fields are needed before delivery.
struct Transient {
    channel: String,
    kind: String,
    capability: Option<String>,
    frame: Message,
}

const MAX_BURST: usize = 8;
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
                // Keep collecting waiting sockets during pool contention.
                // Rotate the batch even on acquisition failure before returning.
                let connection = db.acquire().await;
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
                .fetch_all(&mut *connection?)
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
    writers_per_project: usize,
    slots: Arc<Semaphore>,
}
impl Hub {
    pub(super) fn new(pool_size: u32) -> Self {
        Self {
            feeds: Mutex::default(),
            // Limit queued row locks to half the pool and bound larger pools too.
            writers_per_project: (pool_size as usize / 2).clamp(1, 4),
            slots: Arc::new(Semaphore::new(MAX_SOCKETS)),
        }
    }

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
            writers: Semaphore::new(self.writers_per_project),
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
    forwarding: Option<Forwarding>,
    #[serde(default)]
    refs: Vec<Ref>,
    #[serde(default = "yes")]
    durable: bool,
    #[serde(default)]
    idempotency_key: Option<String>,
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Forwarding {
    channels: Vec<String>,
    max_hops: u8,
    ttl_seconds: u32,
}

impl Forwarding {
    fn validate(&self, a: &Agent, source: &str) -> Result<()> {
        check(
            name(source)
                && (1..=8).contains(&self.channels.len())
                && (1..=8).contains(&self.max_hops)
                && (1..=3600).contains(&self.ttl_seconds),
        )?;
        for (i, channel) in self.channels.iter().enumerate() {
            check(
                name(channel)
                    && channel != "direct"
                    && channel != source
                    && !self.channels[..i].contains(channel),
            )?;
            a.grant(channel)?;
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Forward {
    project: String,
    channel: String,
    from_seq: i64,
    idempotency_key: String,
}

async fn forward_http(
    State(app): State<App>,
    Extension(a): Extension<Agent>,
    Json(input): Json<Forward>,
) -> Result<Json<Value>> {
    forward(&app, &a, input).await.map(Json)
}

pub(super) async fn forward(app: &App, a: &Agent, f: Forward) -> Result<Value> {
    a.scope(&f.project)?;
    check(f.from_seq > 0 && name(&f.channel) && f.channel != "direct")?;
    a.grant(&f.channel)?;
    store(
        app,
        a,
        &f.channel,
        &f.idempotency_key,
        Content::Forward(f.from_seq),
        std::time::Instant::now(),
    )
    .await
}

enum Content {
    Original(Value),
    Forward(i64),
}

// Resolve only server-stored routing fields. No body, identity or proposed
// hop count supplied by a forwarding client can replace the original.
async fn forwarded(
    db: &mut sqlx::PgConnection,
    a: &Agent,
    channel: &str,
    from: i64,
) -> Result<(Value, bool)> {
    sqlx::query_as(
        "SELECT root.payload || jsonb_build_object(
             'root_seq',root.seq,'original_sender',root.sender,'forwarded_from',parent.seq,
             'hops',coalesce((parent.payload->>'hops')::int,0)+1),
             coalesce((parent.payload->>'hops')::int,0) < (root.payload#>>'{forwarding,max_hops}')::int
             AND clock_timestamp() < root.created_at
                + (root.payload#>>'{forwarding,ttl_seconds}')::int * interval '1 second'
         FROM events parent
         JOIN events root ON root.project=parent.project
            AND root.seq=coalesce((parent.payload->>'root_seq')::bigint,parent.seq)
         JOIN agents author ON author.project=root.project AND author.agent=root.sender
         JOIN agents relay ON relay.project=parent.project AND relay.agent=$3
         WHERE parent.project=$1 AND parent.seq=$2 AND relay.token_hash=$4
            AND NOT relay.revoked AND NOT author.revoked
            AND parent.channel=ANY(relay.channels) AND $5=ANY(relay.channels)
            AND root.channel=ANY(author.channels) AND $5=ANY(author.channels)
            AND (root.payload#>'{forwarding,channels}') ? $5
            AND (NOT (root.payload ? 'capability')
                 OR root.payload->>'capability'=ANY(relay.capabilities))",
    )
    .bind(&a.project)
    .bind(from)
    .bind(&a.agent)
    .bind(&a.token_hash)
    .bind(channel)
    .fetch_optional(db)
    .await?
    .ok_or(Error(StatusCode::FORBIDDEN))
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
async fn check_recipient(db: impl sqlx::PgExecutor<'_>, project: &str, to: &str) -> Result<()> {
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT FROM agents WHERE project=$1 AND agent=$2
         AND NOT revoked AND 'direct'=ANY(channels))",
    )
    .bind(project)
    .bind(to)
    .fetch_one(db)
    .await?;
    ensure(exists, StatusCode::FORBIDDEN)
}

pub(super) async fn publish(app: &App, a: &Agent, p: Publish) -> Result<Value> {
    let start = std::time::Instant::now();
    a.scope(&p.project)?;
    if let Some(to) = p.channel.strip_prefix("dm:") {
        check(name(to))?;
        a.grant("direct")?;
        check_recipient(&app.db, &a.project, to).await?;
    } else {
        check(name(&p.channel) && p.channel != "direct")?;
        a.grant(&p.channel)?;
    }
    refs(&p.refs)?;
    check(name(&p.kind) && p.body.is_object() && p.body.to_string().len() <= 16384)?;
    let mut payload = json!({"kind":p.kind,"body":p.body,"refs":p.refs});
    if let Some(capability) = &p.capability {
        check(name(capability))?;
        payload["capability"] = json!(capability);
    }
    if let Some(policy) = p.forwarding {
        check(p.durable)?;
        policy.validate(a, &p.channel)?;
        payload["forwarding"] = json!(policy);
    }
    if !p.durable {
        let feed = app.hub.feed(&a.project);
        check(p.idempotency_key.is_none())?;
        let mut event = payload;
        event["v"] = json!(1);
        event["sender"] = json!(a.agent);
        event["project"] = json!(a.project);
        event["channel"] = json!(p.channel);
        event["untrusted"] = json!(true);
        let _ = feed.transient.send(Arc::new(Transient {
            channel: p.channel,
            kind: p.kind,
            capability: p.capability,
            frame: event_frame(&event),
        }));
        return Ok(json!({"durable":false}));
    }
    let key = p.idempotency_key.ok_or(Error(StatusCode::BAD_REQUEST))?;
    store(app, a, &p.channel, &key, Content::Original(payload), start).await
}

async fn store(
    app: &App,
    a: &Agent,
    channel: &str,
    key: &str,
    content: Content,
    start: std::time::Instant,
) -> Result<Value> {
    check((1..=128).contains(&key.len()) && key.bytes().all(|b| b.is_ascii_graphic()))?;
    let feed = app.hub.feed(&a.project);
    let admission = Instant::now();
    // Keep excess writers out of the pool, within the existing checkout budget.
    let (_permit, acquire, mut connection) =
        timeout(app.db.options().get_acquire_timeout(), async {
            let (permit, queued) = match feed.writers.try_acquire() {
                Ok(permit) => (permit, false),
                Err(_) => (
                    feed.writers
                        .acquire()
                        .await
                        .map_err(|_| Error(StatusCode::SERVICE_UNAVAILABLE))?,
                    true,
                ),
            };
            let acquire = Instant::now();
            let mut connection = app.db.acquire().await?;
            if queued {
                let now = identify(&mut *connection, &a.token_hash).await?;
                validate_identity(a, &now)?;
                if let Some(to) = channel.strip_prefix("dm:") {
                    check_recipient(&mut *connection, &a.project, to).await?;
                }
            }
            Ok::<_, Error>((permit, acquire, connection))
        })
        .await
        .map_err(|_| Error(StatusCode::SERVICE_UNAVAILABLE))??;
    let begin = Instant::now();
    let mut tx = connection.begin().await?;
    let write = Instant::now();
    let (payload, may_insert) = match content {
        Content::Original(payload) => (payload, true),
        Content::Forward(from) => {
            // Check routing, revocation and TTL only after earlier writers finish.
            sqlx::query("SELECT FROM projects WHERE project=$1 FOR UPDATE")
                .bind(&a.project)
                .fetch_one(&mut *tx)
                .await?;
            forwarded(&mut tx, a, channel, from).await?
        }
    };
    // An expired retry can still recover its committed receipt. It cannot
    // create another copy or extend the root's deadline.
    let seq = if may_insert {
        sqlx::query_scalar::<_, i64>(
            // INSERT consumes the locked row before allocating its identity.
            // Only a new event supplies a sequence to advance the project head.
            "WITH locked_project AS MATERIALIZED (
                SELECT project FROM projects WHERE project=$1 FOR UPDATE
             ), appended AS (
                INSERT INTO events(project,sender,channel,idem,payload)
                SELECT project,$2,$3,$4,$5 FROM locked_project
                ON CONFLICT DO NOTHING RETURNING seq
             )
             UPDATE projects SET head=appended.seq FROM appended
             WHERE project=$1 RETURNING head",
        )
        .bind(&a.project)
        .bind(&a.agent)
        .bind(channel)
        .bind(key)
        .bind(&payload)
        .fetch_optional(&mut *tx)
        .await?
    } else {
        None
    };
    let id = if let Some(seq) = seq {
        seq
    } else {
        // A competing insert may have committed while we waited for the
        // project lock. Read its receipt with a fresh READ COMMITTED snapshot.
        sqlx::query_scalar("SELECT seq FROM events WHERE project=$1 AND sender=$2 AND channel=$3 AND idem=$4 AND payload=$5")
            .bind(&a.project).bind(&a.agent).bind(channel).bind(key).bind(payload).fetch_optional(&mut *tx).await?.ok_or(Error(StatusCode::CONFLICT))?
    };
    let commit = Instant::now();
    tx.commit().await?;
    app.limits.commit(
        start,
        seq.is_some(),
        [admission, acquire, begin, write, commit],
    );
    if seq.is_some() {
        feed.changes.send_replace(());
    }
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
    // Drain only frames already waiting, before starting authorization.
    // A scan limit also bounds work for a receiver that matches nothing.
    fn ready(
        &self,
        first: std::result::Result<Arc<Transient>, broadcast::error::RecvError>,
        rx: &mut broadcast::Receiver<Arc<Transient>>,
    ) -> Option<Vec<Message>> {
        let mut frames = Vec::new();
        let mut event = first.ok()?;
        for i in 0..MAX_BURST {
            if i != 0 {
                event = match rx.try_recv() {
                    Ok(v) => v,
                    Err(broadcast::error::TryRecvError::Empty) => break,
                    Err(_) => return None,
                };
            }
            if self.channels.contains(&event.channel)
                && self.kind.as_ref().is_none_or(|k| k == &event.kind)
                && self.capability == event.capability
            {
                frames.push(event.frame.clone());
            }
        }
        Some(frames)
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

fn event_frame(event: &Value) -> Message {
    Message::Text(json!({"type":"event","event":event}).to_string().into())
}

// If a write had to wait, the next frame must pass a fresh check.
async fn sent_without_wait(send: impl Future<Output = Result<()>>) -> Result<bool> {
    let mut send = std::pin::pin!(send);
    let mut ready = true;
    std::future::poll_fn(|cx| {
        let state = send.as_mut().poll(cx);
        if state.is_pending() {
            ready = false;
        }
        state
    })
    .await?;
    Ok(ready)
}

async fn deliver(app: &App, ws: &mut WebSocket, frame: Message) -> Result<()> {
    let start = std::time::Instant::now();
    let result = write_frame(ws, frame).await;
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
    write_frame(ws, Message::Text(v.to_string().into())).await
}
async fn write_frame(ws: &mut WebSocket, frame: Message) -> Result<()> {
    ensure(
        matches!(
            timeout(Duration::from_secs(2), ws.send(frame)).await,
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
    Forward {
        event: Forward,
    },
    Ack {
        seq: i64,
    },
}
async fn session(app: &App, a: &Agent, ws: &mut WebSocket) -> Result<()> {
    let mut stop = app.stop.subscribe();
    let feed = app.hub.feed(&a.project);
    let mut changes = feed.changes.subscribe();
    let mut rx: Option<broadcast::Receiver<Arc<Transient>>> = None;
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
                let Some(frames)=selection.ready(item,rx.as_mut().unwrap()) else{
                    app.limits.lag.fetch_add(1,std::sync::atomic::Ordering::Relaxed);
                    write(ws,json!({"type":"lagged","reconnect":true,"cursor":cursor})).await?;
                    break
                };
                let mut authorized = false;
                for frame in frames {
                    if !authorized {
                        feed.authorize_delivery(&app.db,a,&selection).await?;
                    }
                    authorized = sent_without_wait(deliver(app,ws,frame)).await?;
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
                    Frame::Forward{event}=>{
                        let receipt=forward(app,a,event).await?;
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
                deliver(app, ws, event_frame(&event)).await?;
                cursor = event["seq"].as_i64().unwrap();
            }
        }
    }
    Ok(())
}
pub(super) async fn current(app: &App, a: &Agent) -> Result<Agent> {
    let now = identify(&app.db, &a.token_hash).await?;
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
    fn sample(i: usize, kind: &str) -> Arc<Transient> {
        Arc::new(Transient {
            channel: "project".into(),
            kind: kind.into(),
            capability: None,
            frame: event_frame(&json!(i)),
        })
    }

    #[tokio::test]
    async fn writer_deadline_expires_before_pool_checkout() {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .acquire_timeout(Duration::from_millis(10))
            .connect_lazy_with(
                sqlx::postgres::PgConnectOptions::new()
                    .host("127.0.0.1")
                    .port(0),
            );
        let app = App::new(pool);
        let feed = app.hub.feed("example/project");
        let permit = feed.writers.acquire().await.unwrap();
        assert_eq!(feed.writers.available_permits(), 0);
        let sender = Agent {
            project: "example/project".into(),
            agent: "sample".into(),
            token_hash: vec![],
            channels: vec!["project".into()],
            capabilities: vec![],
        };
        let err = store(
            &app,
            &sender,
            "project",
            "key",
            Content::Original(json!({})),
            Instant::now(),
        )
        .await
        .unwrap_err();
        assert_eq!(err.0, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(app.db.size(), 0);
        drop(permit);
        assert_eq!(feed.writers.available_permits(), 1);
    }

    #[tokio::test]
    async fn ready_frames_are_bounded_filtered_and_sealed() {
        let (tx, mut rx) = broadcast::channel(64);
        let selection = Selection {
            channels: vec!["project".into()],
            kind: Some("note".into()),
            capability: None,
        };
        for i in 0..=MAX_BURST {
            let mut item = sample(i, if i == 1 { "skip" } else { "note" });
            if i == 2 {
                Arc::get_mut(&mut item).unwrap().capability = Some("review".into());
            }
            if i == 3 {
                Arc::get_mut(&mut item).unwrap().channel = "private".into();
            }
            assert!(tx.send(item).is_ok());
        }
        let batch = selection.ready(rx.recv().await, &mut rx).unwrap();
        assert_eq!(rx.len(), 1);
        assert!(tx.send(sample(9, "note")).is_ok());
        let expected: Vec<_> = [0, 4, 5, 6, 7].map(|i| event_frame(&json!(i))).into();
        assert_eq!(batch, expected);
        assert_eq!(selection.ready(rx.recv().await, &mut rx).unwrap().len(), 2);
    }

    #[tokio::test]
    async fn lag_during_collection_is_reported() {
        let (tx, mut rx) = broadcast::channel(2);
        assert!(tx.send(sample(0, "note")).is_ok());
        let first = rx.recv().await;
        for i in 1..=3 {
            assert!(tx.send(sample(i, "note")).is_ok());
        }
        assert!(Selection::default().ready(first, &mut rx).is_none());
    }

    #[tokio::test]
    async fn waiting_for_a_write_invalidates_the_batch_check() {
        assert!(sent_without_wait(async { Ok(()) }).await.unwrap());
        assert!(
            !sent_without_wait(async {
                tokio::task::yield_now().await;
                Ok(())
            })
            .await
            .unwrap()
        );
        assert!(
            sent_without_wait(async { Err(Error(StatusCode::REQUEST_TIMEOUT)) })
                .await
                .is_err()
        );
    }

    #[test]
    fn stalled_reader_observes_lag_and_cannot_expand_ring() {
        let hub = Hub::new(8);
        let feed = hub.feed("example/project");
        let mut stalled = feed.transient.subscribe();
        for i in 0..1000 {
            assert!(feed.transient.send(sample(i, "note")).is_ok());
        }
        assert_eq!(hub.queued(), 64);
        assert!(matches!(
            stalled.try_recv(),
            Err(broadcast::error::TryRecvError::Lagged(936))
        ));
    }
}
