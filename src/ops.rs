use super::*;
use std::{
    collections::HashMap,
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};
use tokio::sync::Semaphore;

struct Bucket {
    at: Instant,
    remaining: f64,
}
impl Bucket {
    fn new(burst: f64) -> Self {
        Self {
            at: Instant::now(),
            remaining: burst,
        }
    }
    fn take(&mut self, rate: f64) -> Result<()> {
        let now = Instant::now();
        self.remaining =
            (self.remaining + now.duration_since(self.at).as_secs_f64() * rate).min(rate * 2.);
        self.at = now;
        ensure(self.remaining >= 1., StatusCode::TOO_MANY_REQUESTS)?;
        self.remaining -= 1.;
        Ok(())
    }
}
struct Client {
    read: Bucket,
    write: Bucket,
}

#[derive(Default)]
struct Phase {
    total_us: AtomicU64,
    over_25ms: AtomicU64,
}

impl Phase {
    fn observe(&self, elapsed: Duration) {
        self.total_us.fetch_add(elapsed.as_micros() as u64, Relaxed);
        if elapsed > Duration::from_millis(25) {
            self.over_25ms.fetch_add(1, Relaxed);
        }
    }

    fn snapshot(&self) -> Value {
        json!({"total_us": self.total_us.load(Relaxed), "over_25ms": self.over_25ms.load(Relaxed)})
    }
}

pub(super) struct Limits {
    pub read_limit: u32,
    pub write_limit: u32,
    auth: Mutex<Bucket>,
    clients: Mutex<HashMap<Vec<u8>, Client>>,
    requests: Semaphore,
    commits: AtomicU64,
    commit_us: AtomicU64,
    admission: Phase,
    acquire: Phase,
    begin: Phase,
    write: Phase,
    commit: Phase,
    pub lag: AtomicU64,
    delivered: AtomicU64,
    send_ns: AtomicU64,
    send_failures: AtomicU64,
    event_inserts: AtomicU64,
    denied: AtomicU64,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            read_limit: 60,
            write_limit: 20,
            auth: Mutex::new(Bucket::new(4000.)),
            clients: Mutex::default(),
            requests: Semaphore::new(96),
            commits: AtomicU64::default(),
            commit_us: AtomicU64::default(),
            admission: Phase::default(),
            acquire: Phase::default(),
            begin: Phase::default(),
            write: Phase::default(),
            commit: Phase::default(),
            lag: AtomicU64::default(),
            delivered: AtomicU64::default(),
            send_ns: AtomicU64::default(),
            send_failures: AtomicU64::default(),
            event_inserts: AtomicU64::default(),
            denied: AtomicU64::default(),
        }
    }
}
impl Limits {
    pub fn charge(&self, a: &Agent, write: bool) -> Result<()> {
        let mut clients = self.clients.lock().unwrap();
        if clients.len() >= 4096 && !clients.contains_key(&a.token_hash) {
            clients.retain(|_, c| c.read.at.elapsed().min(c.write.at.elapsed()).as_secs() < 60);
            ensure(clients.len() < 4096, StatusCode::TOO_MANY_REQUESTS)?;
        }
        let c = clients
            .entry(a.token_hash.clone())
            .or_insert_with(|| Client {
                read: Bucket::new(f64::from(self.read_limit) * 2.),
                write: Bucket::new(f64::from(self.write_limit) * 2.),
            });
        let r = if write {
            c.write.take(f64::from(self.write_limit))
        } else {
            c.read.take(f64::from(self.read_limit))
        };
        if r.is_err() {
            self.denied.fetch_add(1, Relaxed);
        }
        r
    }
    pub fn delivery(&self, start: Instant, success: bool) {
        if success {
            self.send_ns
                .fetch_add(start.elapsed().as_nanos() as u64, Relaxed);
            self.delivered.fetch_add(1, Relaxed);
        } else {
            self.send_failures.fetch_add(1, Relaxed);
        }
    }
    pub fn commit(
        &self,
        start: Instant,
        inserted: bool,
        [admission, acquire, begin, write, commit]: [Instant; 5],
    ) {
        // Count only completed transactions, including idempotent retries.
        let end = Instant::now();
        self.admission.observe(acquire - admission);
        self.acquire.observe(begin - acquire);
        self.begin.observe(write - begin);
        self.write.observe(commit - write);
        self.commit.observe(end - commit);
        if inserted {
            self.event_inserts.fetch_add(1, Relaxed);
        }
        self.commits.fetch_add(1, Relaxed);
        self.commit_us
            .fetch_add((end - start).as_micros() as u64, Relaxed);
    }
}
pub(super) async fn guard(
    State(app): State<App>,
    mut req: Request,
    next: Next,
) -> Result<Response> {
    let _slot = app
        .limits
        .requests
        .try_acquire()
        .map_err(|_| Error(StatusCode::TOO_MANY_REQUESTS))?;
    app.limits.auth.lock().unwrap().take(2000.)?;
    ensure(!req.headers().contains_key("origin"), StatusCode::FORBIDDEN)?;
    let agent = identify(&app.db, &digest(req.headers())?).await?;
    let write = req.method() != axum::http::Method::GET;
    app.limits.charge(&agent, write)?;
    req.extensions_mut().insert(agent);
    let res = tokio::time::timeout(Duration::from_secs(12), next.run(req))
        .await
        .map_err(|_| Error(StatusCode::REQUEST_TIMEOUT))?;
    // Extractor errors may otherwise reflect client-provided values.
    if res.status().is_client_error() {
        return Err(Error(res.status()));
    }
    Ok(res)
}
pub(super) async fn metrics(
    State(app): State<App>,
    Extension(a): Extension<Agent>,
) -> Result<Json<Value>> {
    a.grant("metrics")?;
    let active:i64=sqlx::query_scalar("SELECT count(*) FROM agents WHERE project=$1 AND NOT revoked AND seen>now()-interval '60 seconds'").bind(&a.project).fetch_one(&app.db).await?;
    Ok(Json(
        json!({"active_in_project":active,"process":process_metrics(&app)}),
    ))
}

pub(super) fn process_metrics(app: &App) -> Value {
    let m = &app.limits;
    let rss = std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmRSS:"))
                .and_then(|l| l.split_whitespace().nth(1)?.parse::<u64>().ok())
        });
    json!({"rss_kib":rss,"pool_size":app.db.size(),"pool_idle":app.db.num_idle(),
        "requests_in_flight":96-m.requests.available_permits(),"durable_acks":m.commits.load(Relaxed),"publish_us_total":m.commit_us.load(Relaxed),
        "durable_phases":{"admission":m.admission.snapshot(),"acquire":m.acquire.snapshot(),"begin":m.begin.snapshot(),
            "write":m.write.snapshot(),"commit":m.commit.snapshot()},
        "event_inserts":m.event_inserts.load(Relaxed),"transient_queued":app.hub.queued(),
        "ws_send_ns_total":m.send_ns.load(Relaxed),"ws_send_failures":m.send_failures.load(Relaxed),
        "ws_delivered":m.delivered.load(Relaxed),"lagged":m.lag.load(Relaxed),"rate_denied":m.denied.load(Relaxed)})
}

pub async fn maintain(app: App, retention: Option<i32>) {
    let mut stop = app.stop.subscribe();
    while !*stop.borrow() {
        // Drain large backlogs in short transactions with a pause between batches.
        let delay = match prune(&app.db, retention).await {
            Ok(true) => Duration::from_millis(250),
            Ok(false) => Duration::from_secs(30),
            Err(_) => {
                tracing::warn!("maintenance deferred");
                Duration::from_secs(30)
            }
        };
        tokio::select! {_=stop.changed()=>break,_=tokio::time::sleep(delay)=>{}}
    }
}
async fn prune(db: &PgPool, retention: Option<i32>) -> sqlx::Result<bool> {
    let mut backlog = false;
    for stmt in [
        "DELETE FROM memories WHERE id IN (SELECT id FROM memories WHERE expires_at<=now() ORDER BY expires_at LIMIT 512)",
        "DELETE FROM leases WHERE ctid IN (SELECT ctid FROM leases WHERE expires_at<now()-interval '1 day' LIMIT 512)",
        "DELETE FROM audit WHERE ctid IN (SELECT ctid FROM audit WHERE occurred<now()-interval '90 days' LIMIT 512)",
    ] {
        backlog |= sqlx::query(stmt).execute(db).await?.rows_affected() == 512;
    }
    if let Some(days) = retention {
        let count: i64 = sqlx::query_scalar(
            "WITH removed AS (
                DELETE FROM events WHERE seq IN (
                    SELECT seq FROM events WHERE created_at < now()-$1::int*interval '1 day'
                    ORDER BY seq LIMIT 2048
                ) RETURNING project,seq
            ), advanced AS (
                UPDATE projects p SET pruned_through=greatest(p.pruned_through,r.last)
                FROM (SELECT project,max(seq) AS last FROM removed GROUP BY project) r
                WHERE p.project=r.project
            ) SELECT count(*) FROM removed",
        )
        .bind(days)
        .fetch_one(db)
        .await?;
        backlog |= count == 2048;
    }
    Ok(backlog)
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn phase_deadline_is_strict_and_counts_each_sample() {
        let phase = Phase::default();
        phase.observe(Duration::from_millis(25));
        phase.observe(Duration::from_micros(25001));
        assert_eq!(phase.snapshot(), json!({"total_us":50001,"over_25ms":1}));
    }

    #[test]
    fn failed_send_does_not_count_as_delivery() {
        let m = Limits::default();
        m.delivery(Instant::now(), false);
        assert_eq!(m.send_failures.load(Relaxed), 1);
        assert_eq!(m.delivered.load(Relaxed), 0);
        assert_eq!(m.send_ns.load(Relaxed), 0);
    }
    #[test]
    fn burst_is_finite() {
        let mut b = Bucket::new(40.);
        for _ in 0..40 {
            b.take(20.).unwrap();
        }
        assert_eq!(b.take(20.).unwrap_err().0, StatusCode::TOO_MANY_REQUESTS);
    }
}
