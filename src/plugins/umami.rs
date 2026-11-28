//! Umami events API integration.
//!
//! Every tracked TeamSpeak client is mapped to one Umami distinct ID so both
//! custom events and session level data can be filtered per user. Events are
//! sent through a bounded queue and never block the TeamSpeak observer thread.
//!
//! See <https://docs.umami.is/docs/api/sending-stats>.

use crate::configure::config::Umami;
use log::{debug, info, warn};
use serde_json::{Map, Value, json};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const QUEUE_SIZE: usize = 1024;

pub const EVENT_ENTER: &str = "ts_user_enter";
pub const EVENT_LEAVE: &str = "ts_user_leave";
pub const EVENT_MOVE: &str = "ts_user_move";
pub const EVENT_ONLINE: &str = "ts_user_online";

/// Snapshot of a TeamSpeak client attached to one tracked action.
#[derive(Clone, Debug)]
pub struct UserEvent {
    pub client_id: i64,
    /// TeamSpeak unique identifier, empty for anonymous clients.
    pub unique_identifier: String,
    pub database_id: Option<i64>,
    pub nickname: String,
    pub channel_id: i64,
    pub country: Option<String>,
    /// Unix timestamp in seconds.
    pub timestamp: i64,
}

#[derive(Clone, Debug)]
pub enum UmamiEvent {
    /// A client connected to the server.
    Enter(UserEvent),
    /// A client was already connected when the observer started.
    Online(UserEvent),
    /// A client moved between channels.
    Move {
        user: UserEvent,
        from_channel_id: i64,
    },
    /// A client disconnected from the server.
    Leave {
        user: UserEvent,
        /// Seconds since the client connected, `None` when unknown (snapshot).
        duration: Option<i64>,
        reason_id: i64,
        reason: String,
    },
    Terminate,
}

/// Cheap cloneable handle used by the observer thread.
#[derive(Clone, Debug)]
pub struct UmamiHelper {
    sender: Option<mpsc::Sender<UmamiEvent>>,
}

impl UmamiHelper {
    pub fn create_none() -> Self {
        Self { sender: None }
    }

    pub fn enabled(&self) -> bool {
        self.sender.is_some()
    }

    /// Fire and forget, tracking must never block the observer.
    pub fn send(&self, event: UmamiEvent) {
        let Some(sender) = &self.sender else {
            return;
        };
        match sender.try_send(event) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(_)) => {
                static DROPPED: AtomicU64 = AtomicU64::new(0);
                let dropped = DROPPED.fetch_add(1, Ordering::Relaxed) + 1;
                if dropped == 1 || dropped.is_multiple_of(100) {
                    warn!("Umami event queue is full, {dropped} event(s) dropped");
                }
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {}
        }
    }

    pub async fn terminate(&self) {
        if let Some(sender) = &self.sender {
            sender.send(UmamiEvent::Terminate).await.ok();
        }
    }
}

/// Background worker draining the Umami queue.
pub struct UmamiWorker {
    handler: JoinHandle<anyhow::Result<()>>,
}

impl UmamiWorker {
    pub fn spawn(config: Option<&Umami>, server_id: i64, thread_id: &str) -> (Self, UmamiHelper) {
        let Some(config) = config else {
            return (Self::create_empty(), UmamiHelper::create_none());
        };
        let Some(endpoint) = config.endpoint() else {
            warn!("[{thread_id}] Umami endpoint is empty, tracker disabled");
            return (Self::create_empty(), UmamiHelper::create_none());
        };
        let client = match reqwest::Client::builder().timeout(REQUEST_TIMEOUT).build() {
            Ok(client) => client,
            Err(e) => {
                warn!("[{thread_id}] Unable create Umami HTTP client: {e:?}");
                return (Self::create_empty(), UmamiHelper::create_none());
            }
        };

        let inner = Inner {
            client,
            endpoint,
            website_id: config.website_id().to_string(),
            hostname: config.hostname().to_string(),
            user_agent: config.user_agent(),
            server_id,
            thread_id: thread_id.to_string(),
        };

        let (sender, receiver) = mpsc::channel(QUEUE_SIZE);
        let handler = tokio::spawn(run(inner, receiver));

        (
            Self { handler },
            UmamiHelper {
                sender: Some(sender),
            },
        )
    }

    fn create_empty() -> Self {
        Self {
            handler: tokio::spawn(async { Ok(()) }),
        }
    }

    pub async fn wait(self) -> Result<anyhow::Result<()>, tokio::task::JoinError> {
        self.handler.await
    }
}

struct Inner {
    client: reqwest::Client,
    endpoint: String,
    website_id: String,
    hostname: String,
    user_agent: String,
    server_id: i64,
    thread_id: String,
}

impl Inner {
    async fn post(&self, body: &Value, cache: Option<&str>) -> anyhow::Result<Option<String>> {
        let mut request = self
            .client
            .post(&self.endpoint)
            // Umami rejects requests without a proper User-Agent header.
            .header(reqwest::header::USER_AGENT, &self.user_agent)
            .json(body);
        if let Some(cache) = cache {
            request = request.header("x-umami-cache", cache);
        }

        let response = request.send().await?;
        let status = response.status();
        let content = response.text().await?;

        if !status.is_success() {
            return Err(anyhow::anyhow!(
                "Umami endpoint returned {status}: {content}"
            ));
        }

        let value: Value = serde_json::from_str(&content).unwrap_or(Value::Null);
        if value.get("beep").is_some() {
            debug!(
                "[{}] Umami considered the request as a bot and dropped it",
                self.thread_id
            );
            return Ok(None);
        }
        Ok(value
            .get("cache")
            .and_then(Value::as_str)
            .map(str::to_string))
    }

    /// Stable per-user distinct ID, shared by every event of the same client.
    fn distinct_id(&self, user: &UserEvent) -> String {
        let id = if !user.unique_identifier.is_empty() {
            user.unique_identifier.clone()
        } else if let Some(database_id) = user.database_id {
            format!("db:{database_id}")
        } else {
            format!("clid:{}", user.client_id)
        };
        format!("{}:{id}", self.server_id)
    }

    fn base_payload(&self, user: &UserEvent) -> Map<String, Value> {
        let mut payload = Map::new();
        payload.insert("website".into(), json!(self.website_id));
        payload.insert("hostname".into(), json!(self.hostname));
        payload.insert("url".into(), json!("/teamspeak"));
        payload.insert("title".into(), json!("TeamSpeak"));
        payload.insert("id".into(), json!(self.distinct_id(user)));
        payload.insert("timestamp".into(), json!(user.timestamp));
        payload
    }

    fn base_data(&self, user: &UserEvent) -> Map<String, Value> {
        let mut data = Map::new();
        data.insert("server_id".into(), json!(self.server_id));
        data.insert("nickname".into(), json!(user.nickname));
        if !user.unique_identifier.is_empty() {
            data.insert("uid".into(), json!(user.unique_identifier));
        }
        if let Some(database_id) = user.database_id {
            data.insert("database_id".into(), json!(database_id));
        }
        data.insert("channel_id".into(), json!(user.channel_id));
        if let Some(country) = &user.country
            && !country.is_empty()
        {
            data.insert("country".into(), json!(country));
        }
        data
    }

    async fn identify(
        &self,
        user: &UserEvent,
        cache: Option<&str>,
    ) -> anyhow::Result<Option<String>> {
        let mut payload = self.base_payload(user);
        payload.insert("data".into(), Value::Object(self.base_data(user)));
        self.post(&json!({ "type": "identify", "payload": payload }), cache)
            .await
    }

    async fn event(
        &self,
        user: &UserEvent,
        name: &str,
        extra: Map<String, Value>,
        cache: Option<&str>,
    ) -> anyhow::Result<Option<String>> {
        let mut payload = self.base_payload(user);
        payload.insert("name".into(), json!(name));
        let mut data = self.base_data(user);
        data.extend(extra);
        payload.insert("data".into(), Value::Object(data));
        self.post(&json!({ "type": "event", "payload": payload }), cache)
            .await
    }
}

fn log_error(thread_id: &str, event: &str, client_id: i64, error: &anyhow::Error) {
    warn!("[{thread_id}] Unable send {event} event for client {client_id} to Umami: {error:?}");
}

async fn run(inner: Inner, mut receiver: mpsc::Receiver<UmamiEvent>) -> anyhow::Result<()> {
    info!(
        "[{}] Umami tracker started, endpoint: {}",
        inner.thread_id, inner.endpoint
    );

    // client id -> Umami cache token, keeps every event of a connection in one session.
    let mut sessions: HashMap<i64, String> = HashMap::new();

    while let Some(event) = receiver.recv().await {
        match event {
            UmamiEvent::Terminate => break,
            UmamiEvent::Enter(user) => {
                let client_id = user.client_id;
                let mut cache = sessions.get(&client_id).cloned();
                match inner.identify(&user, cache.as_deref()).await {
                    Ok(token) => cache = token.or(cache),
                    Err(e) => log_error(&inner.thread_id, "identify", client_id, &e),
                }
                match inner
                    .event(&user, EVENT_ENTER, Map::new(), cache.as_deref())
                    .await
                {
                    Ok(token) => cache = token.or(cache),
                    Err(e) => log_error(&inner.thread_id, EVENT_ENTER, client_id, &e),
                }
                if let Some(cache) = cache {
                    sessions.insert(client_id, cache);
                }
            }
            UmamiEvent::Online(user) => {
                let client_id = user.client_id;
                match inner
                    .event(
                        &user,
                        EVENT_ONLINE,
                        Map::new(),
                        sessions.get(&client_id).map(String::as_str),
                    )
                    .await
                {
                    Ok(Some(token)) => {
                        sessions.insert(client_id, token);
                    }
                    Ok(None) => {}
                    Err(e) => log_error(&inner.thread_id, EVENT_ONLINE, client_id, &e),
                }
            }
            UmamiEvent::Move {
                user,
                from_channel_id,
            } => {
                let client_id = user.client_id;
                let mut extra = Map::new();
                extra.insert("from_channel_id".into(), json!(from_channel_id));
                match inner
                    .event(
                        &user,
                        EVENT_MOVE,
                        extra,
                        sessions.get(&client_id).map(String::as_str),
                    )
                    .await
                {
                    Ok(Some(token)) => {
                        sessions.insert(client_id, token);
                    }
                    Ok(None) => {}
                    Err(e) => log_error(&inner.thread_id, EVENT_MOVE, client_id, &e),
                }
            }
            UmamiEvent::Leave {
                user,
                duration,
                reason_id,
                reason,
            } => {
                let mut extra = Map::new();
                if let Some(duration) = duration {
                    extra.insert("duration_seconds".into(), json!(duration));
                }
                extra.insert("reason_id".into(), json!(reason_id));
                if !reason.is_empty() {
                    extra.insert("reason".into(), json!(reason));
                }
                if let Err(e) = inner
                    .event(
                        &user,
                        EVENT_LEAVE,
                        extra,
                        sessions.get(&user.client_id).map(String::as_str),
                    )
                    .await
                {
                    log_error(&inner.thread_id, EVENT_LEAVE, user.client_id, &e);
                }
                sessions.remove(&user.client_id);
            }
        }
    }

    info!("[{}] Umami tracker exited", inner.thread_id);
    Ok(())
}

#[cfg(test)]
mod test {
    use super::*;

    fn inner() -> Inner {
        Inner {
            client: reqwest::Client::new(),
            endpoint: "http://127.0.0.1/api/send".to_string(),
            website_id: "website-id".to_string(),
            hostname: "teamspeak".to_string(),
            user_agent: "ua".to_string(),
            server_id: 1,
            thread_id: "test".to_string(),
        }
    }

    fn user(unique_identifier: &str, database_id: Option<i64>) -> UserEvent {
        UserEvent {
            client_id: 7,
            unique_identifier: unique_identifier.to_string(),
            database_id,
            nickname: "nick".to_string(),
            channel_id: 3,
            country: Some("CN".to_string()),
            timestamp: 1_700_000_000,
        }
    }

    #[test]
    fn test_distinct_id() {
        let inner = inner();
        assert_eq!(inner.distinct_id(&user("uid", Some(5))), "1:uid");
        assert_eq!(inner.distinct_id(&user("", Some(5))), "1:db:5");
        assert_eq!(inner.distinct_id(&user("", None)), "1:clid:7");
    }

    #[test]
    fn test_base_payload() {
        let payload = inner().base_payload(&user("uid", Some(5)));
        assert_eq!(payload.get("website"), Some(&json!("website-id")));
        assert_eq!(payload.get("hostname"), Some(&json!("teamspeak")));
        assert_eq!(payload.get("url"), Some(&json!("/teamspeak")));
        assert_eq!(payload.get("id"), Some(&json!("1:uid")));
        assert_eq!(payload.get("timestamp"), Some(&json!(1_700_000_000)));
    }

    #[test]
    fn test_base_data() {
        let data = inner().base_data(&user("uid", Some(5)));
        assert_eq!(data.get("server_id"), Some(&json!(1)));
        assert_eq!(data.get("nickname"), Some(&json!("nick")));
        assert_eq!(data.get("uid"), Some(&json!("uid")));
        assert_eq!(data.get("database_id"), Some(&json!(5)));
        assert_eq!(data.get("channel_id"), Some(&json!(3)));
        assert_eq!(data.get("country"), Some(&json!("CN")));

        let data = inner().base_data(&user("", None));
        assert!(!data.contains_key("uid"));
        assert!(!data.contains_key("database_id"));
    }

    async fn read_request(stream: &mut tokio::net::TcpStream) -> String {
        use tokio::io::AsyncReadExt;

        let mut buffer = Vec::new();
        let mut chunk = [0u8; 1024];
        loop {
            let size = stream.read(&mut chunk).await.unwrap();
            buffer.extend_from_slice(&chunk[..size]);
            let Some(position) = buffer.windows(4).position(|window| window == b"\r\n\r\n") else {
                continue;
            };
            let header_end = position + 4;
            let headers = String::from_utf8_lossy(&buffer[..header_end]).to_string();
            let content_length = headers
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().unwrap())
                })
                .unwrap_or(0);
            while buffer.len() < header_end + content_length {
                let size = stream.read(&mut chunk).await.unwrap();
                buffer.extend_from_slice(&chunk[..size]);
            }
            return String::from_utf8_lossy(&buffer).to_string();
        }
    }

    async fn respond(stream: &mut tokio::net::TcpStream, body: &str) {
        use tokio::io::AsyncWriteExt;

        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(response.as_bytes()).await.unwrap();
        stream.flush().await.unwrap();
    }

    /// Minimal Umami stand-in: answers one request and reports what it received.
    async fn mock_server(body: &'static str) -> (String, tokio::sync::oneshot::Receiver<String>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (sender, receiver) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let request = read_request(&mut stream).await;
            respond(&mut stream, body).await;
            sender.send(request).ok();
        });
        (format!("http://{addr}/api/send"), receiver)
    }

    #[tokio::test]
    async fn test_send_event_request() {
        let (endpoint, receiver) =
            mock_server(r#"{"cache":"cache-token","sessionId":"session","visitId":"visit"}"#).await;
        let inner = Inner {
            endpoint,
            ..inner()
        };

        let mut extra = Map::new();
        extra.insert("from_channel_id".into(), json!(2));
        let token = inner
            .event(&user("uid", Some(5)), EVENT_MOVE, extra, Some("old-cache"))
            .await
            .unwrap();

        assert_eq!(token.as_deref(), Some("cache-token"));

        let request = receiver.await.unwrap();
        assert!(request.starts_with("POST /api/send HTTP/1.1"));
        assert!(
            request
                .to_ascii_lowercase()
                .contains("x-umami-cache: old-cache")
        );
        assert!(request.contains(r#""type":"event""#));
        assert!(request.contains(r#""name":"ts_user_move""#));
        assert!(request.contains(r#""id":"1:uid""#));
        assert!(request.contains(r#""from_channel_id":2"#));
    }

    #[tokio::test]
    async fn test_send_identify_request() {
        let (endpoint, receiver) = mock_server(r#"{"beep":"boop"}"#).await;
        let inner = Inner {
            endpoint,
            ..inner()
        };

        let token = inner.identify(&user("uid", None), None).await.unwrap();

        assert_eq!(token, None);
        let request = receiver.await.unwrap();
        assert!(request.contains(r#""type":"identify""#));
        assert!(!request.to_ascii_lowercase().contains("x-umami-cache"));
    }

    #[tokio::test]
    async fn test_worker_reuses_session_cache() {
        use crate::configure::config::Umami;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (sender, receiver) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let mut requests = Vec::new();
            for index in 0..3 {
                let (mut stream, _) = listener.accept().await.unwrap();
                requests.push(read_request(&mut stream).await);
                respond(&mut stream, &format!(r#"{{"cache":"cache-{index}"}}"#)).await;
            }
            sender.send(requests).ok();
        });

        let umami: Umami = toml::from_str(&format!(
            r#"enable = true
api-url = "http://{addr}/api/send"
website-id = "00000000-0000-0000-0000-000000000000""#
        ))
        .unwrap();

        let (worker, helper) = UmamiWorker::spawn(Some(&umami), 1, "test");
        helper.send(UmamiEvent::Enter(user("uid", Some(5))));
        helper.send(UmamiEvent::Leave {
            user: user("uid", Some(5)),
            duration: Some(42),
            reason_id: 8,
            reason: String::new(),
        });
        helper.terminate().await;
        worker.wait().await.unwrap().unwrap();

        let requests = receiver.await.unwrap();
        assert!(requests[0].contains(r#""type":"identify""#));
        assert!(requests[1].contains(r#""name":"ts_user_enter""#));
        assert!(
            requests[1]
                .to_ascii_lowercase()
                .contains("x-umami-cache: cache-0")
        );
        assert!(requests[2].contains(r#""name":"ts_user_leave""#));
        assert!(requests[2].contains(r#""duration_seconds":42"#));
        assert!(
            requests[2]
                .to_ascii_lowercase()
                .contains("x-umami-cache: cache-1")
        );
    }
}
