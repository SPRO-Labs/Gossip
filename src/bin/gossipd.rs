use axum::{Router, extract::State, http::StatusCode, routing::get};
use gossip::App;
use sqlx_core::migrate::{Migration, MigrationType, Migrator};
use sqlx_postgres::PgPoolOptions;
use std::{env, net::SocketAddr, time::Duration};
use tokio::{net::TcpListener, signal};

async fn ready(State(app): State<App>) -> StatusCode {
    match sqlx::query_scalar::<_,bool>("SELECT to_regtype('vector') IS NOT NULL AND current_setting('fsync')='on' AND current_setting('synchronous_commit')='on'")
        .fetch_one(&app.db).await {
        Ok(true)=>StatusCode::OK,
        _=>StatusCode::SERVICE_UNAVAILABLE,
    }
}

#[tokio::main(worker_threads = 2)]
async fn main() {
    tracing_subscriber::fmt()
        .json()
        .with_max_level(tracing::Level::INFO)
        .init();
    if let Err(stage) = serve().await {
        tracing::error!(stage, "service failed");
        std::process::exit(1)
    }
}

async fn serve() -> Result<(), &'static str> {
    let addr: SocketAddr = env::var("GOSSIP_BIND")
        .unwrap_or_else(|_| "127.0.0.1:8080".into())
        .parse()
        .map_err(|_| "bind address")?;
    if !addr.ip().is_loopback() && env::var("GOSSIP_ALLOW_REMOTE").as_deref() != Ok("yes") {
        return Err("remote listener disabled");
    }
    let size = env::var("GOSSIP_POOL")
        .unwrap_or_else(|_| "8".into())
        .parse()
        .ok()
        .filter(|n| (2..=64).contains(n))
        .ok_or("pool size")?;
    let db=PgPoolOptions::new().max_connections(size).acquire_timeout(Duration::from_secs(3))
        .after_connect(|conn,_|Box::pin(async move{
            sqlx::query("SELECT set_config('statement_timeout','4s',false),set_config('idle_in_transaction_session_timeout','5s',false),set_config('synchronous_commit','on',false),set_config('timezone','UTC',false)").execute(conn).await?;
            Ok(())
        })).connect(&env::var("DATABASE_URL").map_err(|_|"DATABASE_URL")?).await.map_err(|_|"database connection")?;
    Migrator {
        migrations: include!(concat!(env!("OUT_DIR"), "/embedded.rs")).into(),
        ..Migrator::DEFAULT
    }
    .run(&db)
    .await
    .map_err(|_| "migration")?;
    let mut app = App::new(db.clone());
    app.vector = gossip::vector::Connector::config()?.map(std::sync::Arc::new);
    let worker = app.vector.clone().map(|worker| {
        let pool = db.clone();
        let stop = app.stop.subscribe();
        tokio::spawn(async move { worker.run(&pool, stop).await })
    });
    if ready(State(app.clone())).await != StatusCode::OK {
        return Err("database readiness");
    }
    let days = env::var("GOSSIP_RETENTION_DAYS")
        .ok()
        .map(|v| {
            v.parse()
                .ok()
                .filter(|n| (1..=36500).contains(n))
                .ok_or("retention")
        })
        .transpose()?;
    let maintenance = tokio::spawn(gossip::ops::maintain(app.clone(), days));
    let routes = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/readyz", get(ready))
        .merge(gossip::routes(&app))
        .with_state(app.clone());
    let listener = TcpListener::bind(addr).await.map_err(|_| "listen")?;
    let address = listener.local_addr().map_err(|_| "socket")?;
    tracing::info!(%address,"listening");
    let mut term =
        signal::unix::signal(signal::unix::SignalKind::terminate()).map_err(|_| "signal")?;
    axum::serve(listener, routes)
        .with_graceful_shutdown(async move {
            tokio::select! {_ = signal::ctrl_c()=>{},_ = term.recv()=>{}}
            app.stop.send_replace(true);
        })
        .await
        .map_err(|_| "http")?;
    if let Some(worker) = worker {
        worker.await.map_err(|_| "embedding worker")?;
    }
    maintenance.await.map_err(|_| "maintenance")?;
    db.close().await;
    Ok(())
}
