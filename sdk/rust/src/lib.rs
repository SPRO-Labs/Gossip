//! Gossip v1 client. Treat all received content as untrusted data.
use futures_util::{SinkExt, StreamExt};
use reqwest::{
    Client, RequestBuilder, Url,
    header::{AUTHORIZATION, HeaderValue},
};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::{
    net::TcpStream,
    time::{sleep, timeout},
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async_with_config,
    tungstenite::{
        client::IntoClientRequest,
        protocol::{Message, WebSocketConfig},
    },
};

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    Configuration,
    Transport,
    Status(u16),
    Protocol,
    Lagged,
}
type Result<T> = std::result::Result<T, Error>;

pub struct Gossip {
    client: Client,
    base: Url,
    project: String,
    auth: HeaderValue,
}

impl Gossip {
    pub fn new(origin: &str, project: &str, token: &str) -> Result<Self> {
        let mut base = Url::parse(origin).map_err(|_| Error::Configuration)?;
        let local = matches!(base.host_str(), Some("127.0.0.1" | "[::1]"));
        if !(base.scheme() == "https" || (local && base.scheme() == "http"))
            || !base.username().is_empty()
            || base.password().is_some()
            || base.query().is_some()
            || base.fragment().is_some()
            || base.path() != "/"
        {
            return Err(Error::Configuration);
        }
        base.set_path("/v1/");
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(8))
            .build()
            .map_err(|_| Error::Configuration)?;
        let mut auth =
            HeaderValue::from_str(&format!("Bearer {token}")).map_err(|_| Error::Configuration)?;
        auth.set_sensitive(true);
        Ok(Self {
            client,
            base,
            auth,
            project: project.into(),
        })
    }

    async fn request(&self, req: RequestBuilder, retry: bool) -> Result<Value> {
        let req = req.header(AUTHORIZATION, self.auth.clone());
        for attempt in 0..3 {
            let result = match req.try_clone().ok_or(Error::Configuration)?.send().await {
                Ok(res) if res.status().is_success() => {
                    res.json().await.map_err(|_| Error::Protocol)
                }
                Ok(res) => Err(Error::Status(res.status().as_u16())),
                Err(_) => Err(Error::Transport),
            };
            if attempt == 2
                || !retry
                || !matches!(
                    result,
                    Err(Error::Transport | Error::Status(429 | 502 | 503 | 504))
                )
            {
                return result;
            }
            sleep(Duration::from_millis(
                rand::random_range(50..150) << attempt,
            ))
            .await;
        }
        unreachable!()
    }

    pub async fn join(&self, capabilities: &[&str]) -> Result<Value> {
        let req = self
            .client
            .post(self.base.join("agents/join").unwrap())
            .json(&json!({"project":self.project,"capabilities":capabilities}));
        self.request(req, true).await
    }

    pub async fn send(&self, channel: &str, body: Value, key: &str, kind: &str) -> Result<Value> {
        let req = self
            .client
            .post(self.base.join("events").unwrap())
            .json(&json!({
                "project":self.project,"channel":channel,"body":body,"kind":kind,
                "durable":true,"idempotency_key":key
            }));
        self.request(req, true).await
    }

    pub async fn replay(&self, channel: &str, after: i64) -> Result<Value> {
        let req = self.client.get(self.base.join("events").unwrap()).query(&[
            ("project", self.project.as_str()),
            ("channel", channel),
            ("after", &after.to_string()),
        ]);
        self.request(req, true).await
    }

    pub async fn remember(&self, text: &str, kind: &str, refs: &[Value]) -> Result<Value> {
        let req = self
            .client
            .post(self.base.join("memories").unwrap())
            .json(&json!({
                "project":self.project,"text":text,"kind":kind,"refs":refs
            }));
        self.request(req, false).await
    }

    pub async fn recall(&self, q: &str) -> Result<Value> {
        let req = self
            .client
            .get(self.base.join("memories").unwrap())
            .query(&[("project", self.project.as_str()), ("q", q)]);
        self.request(req, true).await
    }

    pub async fn subscribe(&self, channel: &str, after: i64) -> Result<Subscription> {
        let mut url = self.base.join("stream").unwrap();
        url.set_scheme(if self.base.scheme() == "https" {
            "wss"
        } else {
            "ws"
        })
        .map_err(|_| Error::Configuration)?;
        let mut request = url
            .as_str()
            .into_client_request()
            .map_err(|_| Error::Configuration)?;
        request
            .headers_mut()
            .insert(AUTHORIZATION, self.auth.clone());
        let config = WebSocketConfig::default()
            .max_message_size(Some(131072))
            .max_frame_size(Some(131072));
        let (mut ws, _) = timeout(
            Duration::from_secs(8),
            connect_async_with_config(request, Some(config), true),
        )
        .await
        .map_err(|_| Error::Transport)?
        .map_err(|_| Error::Transport)?;
        let subscription =
            json!({"type":"subscribe","project":self.project,"channels":[channel],"cursor":after});
        ws.send(Message::Text(subscription.to_string().into()))
            .await
            .map_err(|_| Error::Transport)?;
        Ok(Subscription {
            ws,
            project: self.project.clone(),
            channel: channel.to_owned(),
            after,
        })
    }
}

pub struct Subscription {
    ws: WebSocketStream<MaybeTlsStream<TcpStream>>,
    project: String,
    channel: String,
    after: i64,
}
impl Subscription {
    /// Reconnect with the last fully processed cursor on error.
    pub async fn next_event(&mut self) -> Result<Value> {
        loop {
            let msg = self
                .ws
                .next()
                .await
                .ok_or(Error::Transport)?
                .map_err(|_| Error::Transport)?;
            let raw = match msg {
                Message::Text(text) => text,
                Message::Ping(_) | Message::Pong(_) => continue,
                Message::Close(_) => return Err(Error::Transport),
                _ => return Err(Error::Protocol),
            };
            let mut frame: Value = serde_json::from_str(&raw).map_err(|_| Error::Protocol)?;
            match frame["type"].as_str() {
                Some("subscribed") => continue,
                Some("lagged") => return Err(Error::Lagged),
                Some("error") => {
                    return Err(Error::Status(
                        serde_json::from_value(frame["status"].take())
                            .map_err(|_| Error::Protocol)?,
                    ));
                }
                Some("event") => {}
                _ => return Err(Error::Protocol),
            }
            let event = frame["event"].take();
            if event["project"] != self.project || event["channel"] != self.channel {
                return Err(Error::Protocol);
            }
            if let Some(seq) = event.get("seq") {
                let seq = seq.as_i64().ok_or(Error::Protocol)?;
                if seq <= self.after {
                    continue;
                }
                self.after = seq;
            }
            return Ok(event);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rejects_unsafe_origins() {
        for url in [
            "http://host.test",
            "https://user@host.test",
            "https://host.test/?key=x",
            "http://127.0.0.1/path",
        ] {
            assert!(matches!(
                Gossip::new(url, "org/repo", "unused"),
                Err(Error::Configuration)
            ));
        }
    }
}
