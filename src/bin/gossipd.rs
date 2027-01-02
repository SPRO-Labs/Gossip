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
    let recover = match env::args_os().skip(1).collect::<Vec<_>>().as_slice() {
        [] => false,
        [command] if command == "admin-recover" => true,
        _ => return Err("unknown command"),
    };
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
    let url = env::var("DATABASE_URL").map_err(|_| "DATABASE_URL")?;
    let mut db = connect(size, &url).await?;
    Migrator {
        migrations: include!(concat!(env!("OUT_DIR"), "/embedded.rs")).into(),
        ..Migrator::DEFAULT
    }
    .run(&db)
    .await
    .map_err(|_| "migration")?;
    if recover {
        return gossip::admin::recover(&db).await;
    }
    let settings = gossip::admin::load_settings(&db).await?;
    if let Some(pool) = settings.pool_size.filter(|n| *n != size) {
        db.close().await;
        db = connect(pool, &url).await?;
    }
    let mut app = App::configured(db.clone(), &settings);
    app.vector = gossip::vector::Connector::config(&settings)?.map(std::sync::Arc::new);
    let worker = app.vector.clone().map(|worker| {
        let pool = db.clone();
        let stop = app.stop.subscribe();
        tokio::spawn(async move { worker.run(&pool, stop).await })
    });
    if ready(State(app.clone())).await != StatusCode::OK {
        return Err("database readiness");
    }
    let days = if settings.retention_days.is_some() {
        settings.retention_days
    } else {
        env::var("GOSSIP_RETENTION_DAYS")
            .ok()
            .map(|v| {
                v.parse()
                    .ok()
                    .filter(|n| (1..=36500).contains(n))
                    .ok_or("retention")
            })
            .transpose()?
    };
    let maintenance = tokio::spawn(gossip::ops::maintain(app.clone(), days));
    let routes = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/readyz", get(ready))
        .merge(gossip::routes(&app))
        .with_state(app.clone());
    let listener = TcpListener::bind(addr).await.map_err(|_| "listen")?;
    let address = listener.local_addr().map_err(|_| "socket")?;
    let lan_bind = env::var("GOSSIP_LAN_HTTP_BIND")
        .ok()
        .filter(|v| !v.is_empty());
    let lan = lan_bind.is_some();
    let admin = if lan || env::var("GOSSIP_ADMIN").as_deref() == Ok("yes") {
        let bind: SocketAddr = lan_bind
            .or_else(|| env::var("GOSSIP_ADMIN_BIND").ok())
            .unwrap_or_else(|| "127.0.0.1:8081".into())
            .parse()
            .map_err(|_| "admin bind address")?;
        if lan && !gossip::admin::private_ipv4(bind) || !lan && !bind.ip().is_loopback() {
            return Err("invalid administrator listener address");
        }
        let listener = TcpListener::bind(bind).await.map_err(|_| "admin listen")?;
        let admin_address = listener.local_addr().map_err(|_| "admin socket")?;
        let operator = gossip::admin::routes(app.clone(), admin_address, settings, lan).await?;
        let router = if lan {
            gossip::admin::lan_only(routes.clone().merge(operator), admin_address)
        } else {
            operator
        };
        let mut stop = app.stop.subscribe();
        tracing::info!(%admin_address, "admin listening");
        Some(tokio::spawn(async move {
            axum::serve(
                listener,
                router.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .with_graceful_shutdown(async move {
                let _ = stop.wait_for(|stopped| *stopped).await;
            })
            .await
        }))
    } else {
        None
    };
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
    if let Some(admin) = admin {
        admin
            .await
            .map_err(|_| "admin task")?
            .map_err(|_| "admin http")?;
    }
    if let Some(worker) = worker {
        worker.await.map_err(|_| "embedding worker")?;
    }
    maintenance.await.map_err(|_| "maintenance")?;
    db.close().await;
    Ok(())
}

async fn connect(size: u32, url: &str) -> Result<sqlx::PgPool, &'static str> {
    PgPoolOptions::new().max_connections(size).acquire_timeout(Duration::from_secs(3))
        .after_connect(|conn,_|Box::pin(async move{
            sqlx::query("SELECT set_config('statement_timeout','4s',false),set_config('idle_in_transaction_session_timeout','5s',false),set_config('synchronous_commit','on',false),set_config('timezone','UTC',false)").execute(conn).await?;
            Ok(())
        })).connect(url).await.map_err(|_|"database connection")
}
