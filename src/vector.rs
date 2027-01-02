//! One durable work marker per memory. No inference in publish or storage transactions.
use super::*;
use std::{env, future::Future, pin::Pin, time::Duration};
use tokio::sync::Semaphore;
type Task<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub struct Version {
    pub model: String,
    pub dimensions: i32,
}
pub trait EmbeddingProvider: Send + Sync {
    fn embed<'a>(&'a self, version: &'a Version, input: &'a str) -> Task<'a, Option<Vec<f32>>>;
}
pub trait VectorStore: Send + Sync {
    fn save<'a>(
        &'a self,
        db: &'a PgPool,
        id: i64,
        version: &'a Version,
        embedding: &'a str,
    ) -> Task<'a, sqlx::Result<()>>;
    fn nearest<'a>(
        &'a self,
        db: &'a PgPool,
        project: &'a str,
        reference: Option<&'a str>,
        version: &'a Version,
        embedding: &'a str,
        limit: i64,
    ) -> Task<'a, sqlx::Result<Vec<Value>>>;
}
pub struct PgVector;
impl VectorStore for PgVector {
    fn save<'a>(
        &'a self,
        db: &'a PgPool,
        id: i64,
        v: &'a Version,
        embedding: &'a str,
    ) -> Task<'a, sqlx::Result<()>> {
        Box::pin(async move {
            sqlx::query("UPDATE memories SET embedding=$2::text::vector,model=$3,dimensions=$4,attempts=0,retry_at=now()
              WHERE id=$1 AND superseded_by IS NULL AND (expires_at IS NULL OR expires_at>now())")
                .bind(id).bind(embedding).bind(&v.model).bind(v.dimensions).execute(db).await?;
            Ok(())
        })
    }
    fn nearest<'a>(
        &'a self,
        db: &'a PgPool,
        project: &'a str,
        reference: Option<&'a str>,
        v: &'a Version,
        embedding: &'a str,
        limit: i64,
    ) -> Task<'a, sqlx::Result<Vec<Value>>> {
        Box::pin(async move {
            sqlx::query_scalar("WITH scoped AS MATERIALIZED (
                SELECT id,embedding FROM active_memory WHERE project=$1 AND model=$2 AND dimensions=$3 AND embedding IS NOT NULL
                  AND ($4::text IS NULL OR refs @> jsonb_build_array(jsonb_build_object('url',$4::text)))
              ), matches AS (SELECT id,embedding <=> $5::text::vector AS distance FROM scoped ORDER BY distance,id DESC LIMIT $6)
              SELECT item FROM matches JOIN active_memory USING(id) WHERE project=$1 AND distance<1 ORDER BY distance,id DESC")
                .bind(project).bind(&v.model).bind(v.dimensions).bind(reference).bind(embedding).bind(limit).fetch_all(db).await
        })
    }
}

struct Compatible {
    client: reqwest::Client,
    url: reqwest::Url,
}
#[derive(Deserialize)]
struct Batch {
    data: Vec<Prediction>,
}
#[derive(Deserialize)]
struct Prediction {
    embedding: Vec<f32>,
}
impl EmbeddingProvider for Compatible {
    fn embed<'a>(&'a self, v: &'a Version, input: &'a str) -> Task<'a, Option<Vec<f32>>> {
        Box::pin(async move {
            let mut response = self
                .client
                .post(self.url.clone())
                .json(&json!({"input":input,"model":v.model,"dimensions":v.dimensions}))
                .send()
                .await
                .ok()?
                .error_for_status()
                .ok()?;
            let mut bytes = Vec::new();
            while let Some(chunk) = response.chunk().await.ok()? {
                if bytes.len() + chunk.len() > 262144 {
                    return None;
                }
                bytes.extend_from_slice(&chunk);
            }
            let mut batch: Batch = serde_json::from_slice(&bytes).ok()?;
            if batch.data.len() != 1 {
                return None;
            }
            Some(batch.data.pop()?.embedding)
        })
    }
}
pub struct Connector {
    version: Version,
    provider: Box<dyn EmbeddingProvider>,
    store: Box<dyn VectorStore>,
    queries: Semaphore,
}
impl Connector {
    pub fn new(
        version: Version,
        provider: Box<dyn EmbeddingProvider>,
        store: Box<dyn VectorStore>,
    ) -> Self {
        Self {
            version,
            provider,
            store,
            queries: Semaphore::new(2),
        }
    }
    pub fn config(
        settings: &crate::admin::Settings,
    ) -> std::result::Result<Option<Self>, &'static str> {
        if settings.embeddings == Some(false) {
            return Ok(None);
        }
        let Ok(url) = env::var("GOSSIP_EMBED_URL") else {
            return Ok(None);
        };
        let url = reqwest::Url::parse(&url).map_err(|_| "embedding URL")?;
        let local = matches!(url.host_str(), Some("127.0.0.1" | "[::1]"));
        if !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || !(local && matches!(url.scheme(), "http" | "https")
                || url.scheme() == "https"
                    && env::var("GOSSIP_EMBED_EXTERNAL").as_deref() == Ok("yes"))
        {
            return Err("embedding destination");
        }
        let model = settings
            .model
            .clone()
            .or_else(|| env::var("GOSSIP_MODEL").ok())
            .filter(|s| !s.is_empty() && s.len() <= 128)
            .ok_or("embedding model")?;
        let dimensions = settings
            .dimensions
            .or_else(|| env::var("GOSSIP_DIM").ok().and_then(|s| s.parse().ok()))
            .filter(|n| (1..=4096).contains(n))
            .ok_or("dimensions")?;
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(3))
            .build()
            .map_err(|_| "embedding HTTP")?;
        Ok(Some(Self::new(
            Version { model, dimensions },
            Box::new(Compatible { client, url }),
            Box::new(PgVector),
        )))
    }
    async fn vector(&self, input: &str) -> Option<String> {
        let data = self.provider.embed(&self.version, input).await?;
        if data.len() != self.version.dimensions as usize
            || !data.iter().all(|x| x.is_finite())
            || !data.iter().any(|x| *x != 0.)
        {
            return None;
        }
        serde_json::to_string(&data).ok()
    }
    pub(super) async fn search(
        &self,
        db: &PgPool,
        project: &str,
        reference: Option<&str>,
        q: &str,
        limit: i64,
    ) -> Option<Vec<Value>> {
        let _slot = self.queries.try_acquire().ok()?;
        let embedding = tokio::time::timeout(Duration::from_millis(400), self.vector(q))
            .await
            .ok()??;
        self.store
            .nearest(db, project, reference, &self.version, &embedding, limit)
            .await
            .ok()
    }
    // Exactly one worker. A crash before save leaves the row eligible for retry.
    async fn step(&self, db: &PgPool) -> sqlx::Result<bool> {
        let row: Option<(i64, String)> = sqlx::query_as(
            "SELECT id,content FROM active_memory WHERE retry_at<=now()
            AND (embedding IS NULL OR model<>$1 OR dimensions<>$2) ORDER BY retry_at,id LIMIT 1",
        )
        .bind(&self.version.model)
        .bind(self.version.dimensions)
        .fetch_optional(db)
        .await?;
        let Some((id, input)) = row else {
            return Ok(false);
        };
        if let Some(embedding) = self.vector(&input).await {
            self.store.save(db, id, &self.version, &embedding).await?;
            return Ok(true);
        }
        sqlx::query("UPDATE memories SET retry_at=now()+interval '1 second' * (1 << least(8,attempts)),attempts=least(attempts+1,9) WHERE id=$1")
            .bind(id).execute(db).await?;
        tracing::warn!("embedding deferred");
        Ok(false)
    }
    pub async fn run(&self, db: &PgPool, mut stop: watch::Receiver<bool>) {
        while !*stop.borrow() {
            tokio::select! {
                _=stop.changed()=>break,
                _=async{
                    let delay=match self.step(db).await{Ok(true)=>10,Ok(false)=>300,Err(_)=>{tracing::warn!("embedding store unavailable");1000}};
                    tokio::time::sleep(Duration::from_millis(delay)).await
                }=>{}
            }
        }
    }
}
