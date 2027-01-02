use super::*;

const PAGE: usize = 50;

pub(super) fn routes() -> Router<Portal> {
    Router::new()
        .route("/admin/api/projects", get(projects).post(project_change))
        .route("/admin/api/agents", get(agents).post(agent_change))
}

pub(super) fn bad_request() -> AdminError {
    AdminError(StatusCode::BAD_REQUEST)
}

fn missing() -> AdminError {
    AdminError(StatusCode::NOT_FOUND)
}

fn conflict() -> AdminError {
    AdminError(StatusCode::CONFLICT)
}

pub(super) fn valid_project(project: &str) -> bool {
    project.split_once('/').is_some_and(|(org, repo)| {
        name(org)
            && (1..=100).contains(&repo.len())
            && repo
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
    })
}

pub(super) async fn operator(
    portal: &Portal,
    headers: &HeaderMap,
) -> AdminResult<sqlx::Transaction<'static, sqlx::Postgres>> {
    let mut tx = portal.db.begin().await?;
    // Order operational requests with password changes, recovery and logout.
    let must_change: bool = sqlx::query_scalar("SELECT must_change FROM admin_account FOR SHARE")
        .fetch_one(&mut *tx)
        .await?;
    authorize(&mut *tx, headers, portal.lan).await?;
    if must_change {
        return Err(forbidden());
    }
    Ok(tx)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProjectPage {
    #[serde(default)]
    after: String,
}

async fn projects(
    State(portal): State<Portal>,
    headers: HeaderMap,
    Query(query): Query<ProjectPage>,
) -> AdminResult<Json<Value>> {
    let mut tx = operator(&portal, &headers).await?;
    if !query.after.is_empty() && !valid_project(&query.after) {
        return Err(bad_request());
    }
    let rows: Vec<(String, Option<String>, bool)> = sqlx::query_as(
        "SELECT project,display_name,archived FROM projects
         WHERE project>$1 ORDER BY project LIMIT 51",
    )
    .bind(query.after)
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    let next = (rows.len() > PAGE).then(|| &rows[PAGE - 1].0);
    Ok(Json(json!({
        "items": rows.iter().take(PAGE).map(|(project, label, archived)| json!({
            "project":project,"display_name":label,"archived":archived,
        })).collect::<Vec<_>>(), "next": next
    })))
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum ProjectAction {
    Create,
    Edit,
    Archive,
    Restore,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProjectChange {
    project: String,
    action: ProjectAction,
    display_name: Option<String>,
}

async fn project_change(
    State(portal): State<Portal>,
    headers: HeaderMap,
    Json(input): Json<ProjectChange>,
) -> AdminResult<Json<Value>> {
    let mut tx = operator(&portal, &headers).await?;
    if !valid_project(&input.project)
        || input.display_name.as_ref().is_some_and(|v| {
            v.trim().is_empty() || v.chars().count() > 120 || v.chars().any(char::is_control)
        })
    {
        return Err(bad_request());
    }
    // Lock in the same order as agent changes and durable appends.
    let action = match input.action {
        ProjectAction::Create => {
            let result = sqlx::query(
                "INSERT INTO projects(project,display_name) VALUES($1,$2) ON CONFLICT DO NOTHING",
            )
            .bind(&input.project)
            .bind(input.display_name)
            .execute(&mut *tx)
            .await?;
            if result.rows_affected() == 0 {
                return Err(conflict());
            }
            "project_created"
        }
        ProjectAction::Edit => {
            lock_project(&mut tx, &input.project).await?;
            sqlx::query("UPDATE projects SET display_name=$2 WHERE project=$1")
                .bind(&input.project)
                .bind(input.display_name)
                .execute(&mut *tx)
                .await?;
            "project_edited"
        }
        ProjectAction::Archive | ProjectAction::Restore => {
            lock_project(&mut tx, &input.project).await?;
            let archived = matches!(input.action, ProjectAction::Archive);
            sqlx::query("UPDATE projects SET archived=$2 WHERE project=$1")
                .bind(&input.project)
                .bind(archived)
                .execute(&mut *tx)
                .await?;
            if archived {
                sqlx::query("UPDATE agents SET revoked=true WHERE project=$1 AND NOT revoked")
                    .bind(&input.project)
                    .execute(&mut *tx)
                    .await?;
                "project_archived"
            } else {
                "project_restored"
            }
        }
    };
    audit(&mut tx, &input.project, None, action).await?;
    tx.commit().await?;
    Ok(Json(json!({"project":input.project})))
}

async fn lock_project(db: &mut sqlx::PgConnection, project: &str) -> AdminResult<bool> {
    sqlx::query_scalar("SELECT archived FROM projects WHERE project=$1 FOR UPDATE")
        .bind(project)
        .fetch_optional(db)
        .await?
        .ok_or_else(missing)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AgentPage {
    project: String,
    #[serde(default)]
    after: String,
}

#[derive(sqlx::FromRow, serde::Serialize)]
struct AgentRow {
    agent: String,
    channels: Vec<String>,
    revoked: bool,
    removed: bool,
    online: bool,
}

async fn agents(
    State(portal): State<Portal>,
    headers: HeaderMap,
    Query(query): Query<AgentPage>,
) -> AdminResult<Json<Value>> {
    let mut tx = operator(&portal, &headers).await?;
    if !valid_project(&query.project) || (!query.after.is_empty() && !name(&query.after)) {
        return Err(bad_request());
    }
    let rows: Vec<AgentRow> = sqlx::query_as(
        "SELECT agent,channels,revoked,removed,(NOT revoked AND coalesce(seen>now()-interval '60 seconds',false)) AS online
         FROM agents WHERE project=$1 AND agent>$2 ORDER BY agent LIMIT 51",
    )
    .bind(&query.project)
    .bind(query.after)
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    let next = (rows.len() > PAGE).then(|| &rows[PAGE - 1].agent);
    Ok(Json(json!({
        "items": &rows[..rows.len().min(PAGE)], "next":next
    })))
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum AgentAction {
    Create,
    Edit,
    Disable,
    Remove,
    Restore,
    Rotate,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AgentChange {
    project: String,
    agent: String,
    action: AgentAction,
    channels: Option<Vec<String>>,
}

async fn agent_change(
    State(portal): State<Portal>,
    headers: HeaderMap,
    Json(input): Json<AgentChange>,
) -> AdminResult<Json<Value>> {
    let mut tx = operator(&portal, &headers).await?;
    if !valid_project(&input.project) || !name(&input.agent) {
        return Err(bad_request());
    }
    let archived = lock_project(&mut tx, &input.project).await?;
    let mut issued = None;
    let action = match input.action {
        AgentAction::Create | AgentAction::Edit => {
            let channels = input.channels.ok_or_else(bad_request)?;
            if !(1..=32).contains(&channels.len())
                || channels
                    .iter()
                    .enumerate()
                    .any(|(i, c)| !name(c) || channels[..i].contains(c))
            {
                return Err(bad_request());
            }
            if matches!(input.action, AgentAction::Create) {
                if archived {
                    return Err(conflict());
                }
                let fresh = token()?;
                let result = sqlx::query(
                    "INSERT INTO agents(project,agent,channels,token_hash)
                    VALUES($1,$2,$3,$4) ON CONFLICT (project,agent) DO NOTHING",
                )
                .bind(&input.project)
                .bind(&input.agent)
                .bind(channels)
                .bind(hash(&fresh))
                .execute(&mut *tx)
                .await?;
                if result.rows_affected() == 0 {
                    return Err(conflict());
                }
                issued = Some(fresh);
                "agent_created"
            } else {
                let result = sqlx::query(
                    "UPDATE agents SET channels=$3 WHERE project=$1 AND agent=$2 AND NOT removed",
                )
                .bind(&input.project)
                .bind(&input.agent)
                .bind(channels)
                .execute(&mut *tx)
                .await?;
                if result.rows_affected() == 0 {
                    return Err(missing());
                }
                "agent_permissions_changed"
            }
        }
        AgentAction::Disable | AgentAction::Remove => {
            let remove = matches!(input.action, AgentAction::Remove);
            let result = sqlx::query(
                "UPDATE agents SET revoked=true,removed=removed OR $3,seen=NULL
                WHERE project=$1 AND agent=$2",
            )
            .bind(&input.project)
            .bind(&input.agent)
            .bind(remove)
            .execute(&mut *tx)
            .await?;
            if result.rows_affected() == 0 {
                return Err(missing());
            }
            if remove {
                "agent_removed"
            } else {
                "agent_disabled"
            }
        }
        AgentAction::Restore | AgentAction::Rotate => {
            if archived {
                return Err(conflict());
            }
            let restore = matches!(input.action, AgentAction::Restore);
            let fresh = token()?;
            let result = sqlx::query(
                "UPDATE agents SET token_hash=$3,removed=false,revoked=false,seen=NULL
                WHERE project=$1 AND agent=$2 AND ($4 OR NOT revoked)",
            )
            .bind(&input.project)
            .bind(&input.agent)
            .bind(hash(&fresh))
            .bind(restore)
            .execute(&mut *tx)
            .await?;
            if result.rows_affected() == 0 {
                return Err(missing());
            }
            issued = Some(fresh);
            if restore {
                "agent_restored"
            } else {
                "agent_rotated"
            }
        }
    };
    audit(&mut tx, &input.project, Some(&input.agent), action).await?;
    tx.commit().await?;
    let mut result = json!({"project":input.project,"agent":input.agent});
    if let Some(token) = issued {
        result["token"] = json!(token);
    }
    Ok(Json(result))
}

async fn audit(
    db: &mut sqlx::PgConnection,
    project: &str,
    agent: Option<&str>,
    action: &str,
) -> AdminResult<()> {
    sqlx::query("INSERT INTO admin_audit(action,project,agent) VALUES($1,$2,$3)")
        .bind(action)
        .bind(project)
        .bind(agent)
        .execute(db)
        .await?;
    Ok(())
}
