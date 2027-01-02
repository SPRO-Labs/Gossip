//! Operator-only routes with a separate session and credential domain.
mod lifecycle;
mod operations;
pub use operations::{Settings, load as load_settings};

use super::*;
use argon2::{Argon2, PasswordHash, PasswordHasher, PasswordVerifier, password_hash::SaltString};
use axum::{extract::ConnectInfo, http::header, response::Html};
use std::{
    net::SocketAddr,
    sync::Mutex,
    time::{Duration, Instant},
};
use tokio::sync::Semaphore;

const COOKIE: &str = "__Host-gossip-admin";
const LAN_COOKIE: &str = "gossip-lan-admin";
type AdminResult<T> = std::result::Result<T, AdminError>;
struct AdminError(StatusCode);
impl IntoResponse for AdminError {
    fn into_response(self) -> Response {
        (self.0, Json(json!({"error": self.0.canonical_reason()}))).into_response()
    }
}
impl From<sqlx::Error> for AdminError {
    fn from(_: sqlx::Error) -> Self {
        unavailable()
    }
}
fn unavailable() -> AdminError {
    AdminError(StatusCode::SERVICE_UNAVAILABLE)
}
fn unauthorized() -> AdminError {
    AdminError(StatusCode::UNAUTHORIZED)
}
fn forbidden() -> AdminError {
    AdminError(StatusCode::FORBIDDEN)
}

#[derive(Clone)]
struct Portal {
    db: PgPool,
    address: SocketAddr,
    lan: bool,
    app: App,
    settings: Settings,
    attempts: Arc<Mutex<Vec<Instant>>>,
    hashing: Arc<Semaphore>,
    requests: Arc<Semaphore>,
}

fn random() -> AdminResult<[u8; 32]> {
    let mut bytes = [0; 32];
    getrandom::fill(&mut bytes).map_err(|_| unavailable())?;
    Ok(bytes)
}
fn token() -> AdminResult<String> {
    Ok(random()?.iter().map(|b| format!("{b:02x}")).collect())
}
fn hash(value: &str) -> Vec<u8> {
    Sha256::digest(value.as_bytes()).to_vec()
}
fn valid_password(value: &str) -> bool {
    (12..=256).contains(&value.len()) && !value.chars().any(char::is_control) && value != "admin"
}
fn files_secret(path: &std::path::Path) -> Result<String> {
    use std::{io::Read, os::unix::fs::PermissionsExt};
    let file = std::fs::File::open(path).map_err(|_| Error(StatusCode::BAD_REQUEST))?;
    let metadata = file
        .metadata()
        .map_err(|_| Error(StatusCode::BAD_REQUEST))?;
    check(
        metadata.is_file() && metadata.len() <= 258 && metadata.permissions().mode() & 0o077 == 0,
    )?;
    let mut value = String::new();
    file.take(258)
        .read_to_string(&mut value)
        .map_err(|_| Error(StatusCode::BAD_REQUEST))?;
    let value = value.trim_end_matches(['\r', '\n']).to_owned();
    check(valid_password(&value))?;
    Ok(value)
}
async fn password_hash(
    password: String,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
    previous: Option<String>,
) -> AdminResult<String> {
    let salt = SaltString::encode_b64(&random()?).map_err(|_| unavailable())?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        if let Some(previous) = previous {
            let old = PasswordHash::new(&previous).map_err(|_| unavailable())?;
            if Argon2::default()
                .verify_password(password.as_bytes(), &old)
                .is_ok()
            {
                return Err(AdminError(StatusCode::BAD_REQUEST));
            }
        }
        Argon2::default()
            .hash_password(password.as_bytes(), &salt)
            .map(|h| h.to_string())
            .map_err(|_| unavailable())
    })
    .await
    .map_err(|_| unavailable())?
}

/// Local operator command. Applies only to an existing administrator.
pub async fn recover(db: &PgPool) -> std::result::Result<(), &'static str> {
    let path = std::env::var_os("GOSSIP_ADMIN_RECOVERY_PASSWORD_FILE")
        .ok_or("admin recovery password file required")?;
    let password = files_secret(path.as_ref()).map_err(|_| "admin recovery password file")?;
    let encoded = password_hash(password, None, None)
        .await
        .map_err(|_| "admin password hashing")?;
    let mut tx = db.begin().await.map_err(|_| "admin recovery transaction")?;
    let result = sqlx::query(
        "UPDATE admin_account SET password_hash=$1,bootstrap_proof=NULL,must_change=true",
    )
    .bind(encoded)
    .execute(&mut *tx)
    .await
    .map_err(|_| "admin recovery update")?;
    if result.rows_affected() != 1 {
        return Err("admin account does not exist");
    }
    sqlx::query("DELETE FROM admin_sessions")
        .execute(&mut *tx)
        .await
        .map_err(|_| "admin recovery sessions")?;
    sqlx::query("INSERT INTO admin_audit(action) VALUES('operator_recovery')")
        .execute(&mut *tx)
        .await
        .map_err(|_| "admin recovery audit")?;
    tx.commit().await.map_err(|_| "admin recovery commit")
}

pub async fn routes(
    app: App,
    address: SocketAddr,
    settings: Settings,
    lan: bool,
) -> std::result::Result<Router, &'static str> {
    if lan && !private_ipv4(address) || !lan && !address.ip().is_loopback() {
        return Err("invalid administrator listener address");
    }
    let db = app.db.clone();
    let exists: bool = sqlx::query_scalar("SELECT EXISTS(SELECT FROM admin_account)")
        .fetch_one(&db)
        .await
        .map_err(|_| "admin account")?;
    if lan
        && exists
        && sqlx::query_scalar::<_, bool>("SELECT bootstrap_proof IS NOT NULL FROM admin_account")
            .fetch_one(&db)
            .await
            .map_err(|_| "admin account")?
    {
        return Err("finish existing loopback bootstrap before enabling LAN");
    }
    if !exists {
        let (password, proof) = match (
            std::env::var_os("GOSSIP_ADMIN_INITIAL_PASSWORD_FILE"),
            std::env::var_os("GOSSIP_ADMIN_BOOTSTRAP_PROOF_FILE"),
        ) {
            (Some(path), None) if !lan => (
                files_secret(path.as_ref()).map_err(|_| "admin initial password file")?,
                None,
            ),
            (None, Some(path)) => {
                let proof =
                    files_secret(path.as_ref()).map_err(|_| "admin bootstrap proof file")?;
                if proof.len() != 64 || !proof.bytes().all(|b| b.is_ascii_hexdigit()) {
                    return Err("admin bootstrap proof must be 64 hexadecimal characters");
                }
                if lan {
                    (proof, None)
                } else {
                    ("admin".into(), Some(hash(&proof)))
                }
            }
            _ => return Err("admin requires exactly one initial password or bootstrap proof file"),
        };
        let encoded = password_hash(password, None, None)
            .await
            .map_err(|_| "admin password hashing")?;
        sqlx::query(
            "WITH setup AS (
                INSERT INTO admin_account(password_hash, bootstrap_proof) VALUES($1,$2)
                ON CONFLICT DO NOTHING RETURNING id
             ) INSERT INTO admin_audit(action) SELECT 'initialized' FROM setup",
        )
        .bind(encoded)
        .bind(proof)
        .execute(&db)
        .await
        .map_err(|_| "admin setup")?;
    }
    let request_limit = (db.options().get_max_connections() as usize / 2).clamp(1, 4);
    let portal = Portal {
        db,
        address,
        lan,
        app,
        settings,
        attempts: Arc::default(),
        hashing: Arc::new(Semaphore::new(1)),
        requests: Arc::new(Semaphore::new(request_limit)),
    };
    Ok(Router::new()
        .route("/admin", get(|| async { Html(include_str!("index.html")) }))
        .route(
            "/admin/app.js",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "text/javascript")],
                    include_str!("app.js"),
                )
            }),
        )
        .route(
            "/admin/style.css",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "text/css")],
                    include_str!("style.css"),
                )
            }),
        )
        .route("/admin/api/login", post(login))
        .route("/admin/api/session", get(session))
        .route("/admin/api/password", post(change))
        .route("/admin/api/logout", post(logout))
        .merge(lifecycle::routes())
        .merge(operations::routes())
        .layer(DefaultBodyLimit::max(4096))
        .layer(middleware::from_fn_with_state(portal.clone(), direct))
        .with_state(portal))
}

pub fn private_ipv4(address: SocketAddr) -> bool {
    matches!(address.ip(), std::net::IpAddr::V4(ip) if ip.is_private() && !matches!(ip.octets()[3], 0 | 255))
}

fn peer_allowed(address: SocketAddr, peer: SocketAddr, lan: bool) -> bool {
    if lan {
        matches!((address.ip(), peer.ip()),
            (std::net::IpAddr::V4(bind), std::net::IpAddr::V4(source))
                if private_ipv4(address) && source.is_private() && bind.octets()[..3] == source.octets()[..3])
    } else {
        peer.ip().is_loopback()
    }
}

fn direct_request(req: &Request, address: SocketAddr, lan: bool) -> bool {
    let headers = req.headers();
    req.extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .is_some_and(|peer| peer_allowed(address, peer.0, lan))
        && headers.get(header::HOST).and_then(|h| h.to_str().ok())
            == Some(address.to_string().as_str())
        && !headers.keys().any(|k| {
            let name = k.as_str();
            name == "forwarded" || name.starts_with("x-forwarded-") || name == "x-real-ip"
        })
}

pub fn lan_only(router: Router, address: SocketAddr) -> Router {
    router.layer(middleware::from_fn_with_state(address, check_lan))
}

async fn check_lan(
    State(address): State<SocketAddr>,
    req: Request,
    next: Next,
) -> AdminResult<Response> {
    if !direct_request(&req, address, true) {
        return Err(forbidden());
    }
    Ok(next.run(req).await)
}

async fn direct(State(portal): State<Portal>, req: Request, next: Next) -> AdminResult<Response> {
    let headers = req.headers();
    let authority = portal.address.to_string();
    let origin = format!("http://{authority}");
    let origin_header = headers.get(header::ORIGIN).and_then(|h| h.to_str().ok());
    if !direct_request(&req, portal.address, portal.lan)
        || (req.method() != axum::http::Method::GET && origin_header != Some(origin.as_str()))
        || headers
            .get("sec-fetch-site")
            .is_some_and(|v| v != "same-origin" && v != "none")
    {
        return Err(forbidden());
    }
    let _slot = portal
        .requests
        .try_acquire()
        .map_err(|_| AdminError(StatusCode::TOO_MANY_REQUESTS))?;
    let mut response = tokio::time::timeout(Duration::from_secs(12), next.run(req))
        .await
        .map_err(|_| AdminError(StatusCode::REQUEST_TIMEOUT))?;
    // Strip extractor details that could include submitted values.
    if response.status().is_client_error() {
        response = AdminError(response.status()).into_response();
    }
    let headers = response.headers_mut();
    for (key, value) in [
        ("cache-control", "no-store"),
        ("x-content-type-options", "nosniff"),
        ("referrer-policy", "no-referrer"),
        (
            "content-security-policy",
            "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'",
        ),
    ] {
        headers.insert(key, value.parse().unwrap());
    }
    Ok(response)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Login {
    username: String,
    password: String,
    proof: Option<String>,
}

fn attempt(portal: &Portal) -> AdminResult<tokio::sync::OwnedSemaphorePermit> {
    let mut attempts = portal.attempts.lock().unwrap();
    let now = Instant::now();
    attempts.retain(|t| now.duration_since(*t) < Duration::from_secs(60));
    if attempts.len() >= 8 {
        return Err(AdminError(StatusCode::TOO_MANY_REQUESTS));
    }
    let permit = portal
        .hashing
        .clone()
        .try_acquire_owned()
        .map_err(|_| AdminError(StatusCode::TOO_MANY_REQUESTS))?;
    attempts.push(now);
    Ok(permit)
}

async fn login(State(portal): State<Portal>, Json(input): Json<Login>) -> AdminResult<Response> {
    let permit = attempt(&portal)?;
    let (encoded, proof, must_change): (String, bool, bool) = sqlx::query_as(
        "SELECT password_hash, bootstrap_proof IS NOT NULL, must_change FROM admin_account",
    )
    .fetch_one(&portal.db)
    .await?;
    if input.username != "admin" || input.password.len() > 256 {
        return Err(unauthorized());
    }
    // Compare the proof in PostgreSQL using the same digest for every attempt.
    if proof {
        let allowed: bool =
            sqlx::query_scalar("SELECT coalesce(bootstrap_proof=$1,false) FROM admin_account")
                .bind(hash(input.proof.as_deref().unwrap_or_default()))
                .fetch_one(&portal.db)
                .await?;
        if !allowed {
            return Err(unauthorized());
        }
    }
    let candidate = encoded.clone();
    let verified = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        PasswordHash::new(&candidate).is_ok_and(|stored| {
            Argon2::default()
                .verify_password(input.password.as_bytes(), &stored)
                .is_ok()
        })
    })
    .await
    .map_err(|_| unavailable())?;
    if !verified {
        return Err(unauthorized());
    }
    let sid = token()?;
    let csrf = token()?;
    let mut tx = portal.db.begin().await?;
    let current: String = sqlx::query_scalar("SELECT password_hash FROM admin_account FOR UPDATE")
        .fetch_one(&mut *tx)
        .await?;
    if current != encoded {
        return Err(unauthorized());
    }
    sqlx::query("DELETE FROM admin_sessions WHERE expires_at<=now()")
        .execute(&mut *tx)
        .await?;
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM admin_sessions")
        .fetch_one(&mut *tx)
        .await?;
    if count >= 32 {
        return Err(AdminError(StatusCode::TOO_MANY_REQUESTS));
    }
    sqlx::query("INSERT INTO admin_sessions VALUES($1,$2,now()+interval '30 minutes')")
        .bind(hash(&sid))
        .bind(hash(&csrf))
        .execute(&mut *tx)
        .await?;
    sqlx::query("INSERT INTO admin_audit(action) VALUES('login')")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok((
        [(header::SET_COOKIE, cookie(&sid, 1800, portal.lan))],
        Json(json!({"csrf":csrf, "must_change":must_change})),
    )
        .into_response())
}

fn cookie(sid: &str, age: u32, lan: bool) -> String {
    if lan {
        return format!(
            "{LAN_COOKIE}={sid}; Path=/admin; HttpOnly; SameSite=Strict; Max-Age={age}"
        );
    }
    format!("{COOKIE}={sid}; Path=/; Secure; HttpOnly; SameSite=Strict; Max-Age={age}")
}

fn session_id(headers: &HeaderMap, lan: bool) -> AdminResult<Vec<u8>> {
    let prefix = if lan {
        "gossip-lan-admin="
    } else {
        "__Host-gossip-admin="
    };
    let value = headers
        .get(header::COOKIE)
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.split(';').find_map(|c| c.trim().strip_prefix(prefix)))
        .filter(|s| s.len() == 64 && s.bytes().all(|v| v.is_ascii_hexdigit()))
        .ok_or_else(unauthorized)?;
    Ok(hash(value))
}

async fn session(State(portal): State<Portal>, headers: HeaderMap) -> AdminResult<Json<Value>> {
    let force: Option<bool> = sqlx::query_scalar(
        "SELECT must_change FROM admin_account
         WHERE EXISTS(SELECT FROM admin_sessions WHERE digest=$1 AND expires_at>now())",
    )
    .bind(session_id(&headers, portal.lan)?)
    .fetch_optional(&portal.db)
    .await?;
    Ok(Json(
        json!({"must_change": force.ok_or_else(unauthorized)?}),
    ))
}

async fn authorize(
    db: impl sqlx::PgExecutor<'_>,
    headers: &HeaderMap,
    lan: bool,
) -> AdminResult<Vec<u8>> {
    let sid = session_id(headers, lan)?;
    let csrf = headers
        .get("x-csrf-token")
        .and_then(|h| h.to_str().ok())
        .filter(|v| v.len() == 64)
        .ok_or_else(forbidden)?;
    let valid: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT FROM admin_sessions WHERE digest=$1 AND csrf=$2 AND expires_at>now())"
    ).bind(&sid).bind(hash(csrf)).fetch_one(db).await?;
    if !valid {
        return Err(forbidden());
    }
    Ok(sid)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Password {
    password: String,
}

async fn change(
    State(portal): State<Portal>,
    headers: HeaderMap,
    Json(input): Json<Password>,
) -> AdminResult<Response> {
    authorize(&portal.db, &headers, portal.lan).await?;
    if !valid_password(&input.password) {
        return Err(AdminError(StatusCode::BAD_REQUEST));
    }
    let permit = attempt(&portal)?;
    let previous = if portal.lan {
        Some(
            sqlx::query_scalar("SELECT password_hash FROM admin_account")
                .fetch_one(&portal.db)
                .await?,
        )
    } else {
        None
    };
    let encoded = password_hash(input.password, Some(permit), previous).await?;
    let mut tx = portal.db.begin().await?;
    sqlx::query("SELECT id FROM admin_account FOR UPDATE")
        .fetch_one(&mut *tx)
        .await?;
    authorize(&mut *tx, &headers, portal.lan).await?;
    sqlx::query("UPDATE admin_account SET password_hash=$1,bootstrap_proof=NULL,must_change=false")
        .bind(encoded)
        .execute(&mut *tx)
        .await?;
    sqlx::query("DELETE FROM admin_sessions")
        .execute(&mut *tx)
        .await?;
    sqlx::query("INSERT INTO admin_audit(action) VALUES('password_changed')")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok((
        [(header::SET_COOKIE, cookie("", 0, portal.lan))],
        StatusCode::NO_CONTENT,
    )
        .into_response())
}

async fn logout(State(portal): State<Portal>, headers: HeaderMap) -> AdminResult<Response> {
    let mut tx = portal.db.begin().await?;
    sqlx::query("SELECT id FROM admin_account FOR UPDATE")
        .fetch_one(&mut *tx)
        .await?;
    let sid = authorize(&mut *tx, &headers, portal.lan).await?;
    sqlx::query("DELETE FROM admin_sessions WHERE digest=$1")
        .bind(sid)
        .execute(&mut *tx)
        .await?;
    sqlx::query("INSERT INTO admin_audit(action) VALUES('logout')")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok((
        [(header::SET_COOKIE, cookie("", 0, portal.lan))],
        StatusCode::NO_CONTENT,
    )
        .into_response())
}

#[cfg(test)]
mod lan_tests {
    use super::*;

    #[test]
    fn private_lan_requires_a_specific_ipv4_peer_in_its_subnet() {
        let address = "192.168.1.62:8080".parse().unwrap();
        for (peer, allowed) in [
            ("192.168.1.15:9090", true),
            ("192.168.2.15:9090", false),
            ("127.0.0.1:9090", false),
            ("8.8.8.8:9090", false),
        ] {
            assert_eq!(peer_allowed(address, peer.parse().unwrap(), true), allowed);
        }
        assert!(!private_ipv4("0.0.0.0:8080".parse().unwrap()));
        assert!(!private_ipv4("8.8.8.8:8080".parse().unwrap()));
    }
}
