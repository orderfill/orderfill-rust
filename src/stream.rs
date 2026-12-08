//! Live updates over one WebSocket.
//!
//! A background task owns the socket. It reconnects forever with capped, full-jitter
//! backoff and re-subscribes to everything it was watching, because a bot that silently
//! stops seeing its own fills after a network blip is worse than one that keeps trying.
//! A rejected token is the one thing it does not retry (spec §10.3).

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{sleep, timeout, Instant};
use tokio_tungstenite::tungstenite::Message;

use crate::error::{Error, ErrorCode, Result};
use crate::types::StreamName;

pub const DEFAULT_STREAM_URL: &str = "wss://api.orderfill.trade/v1/ws";

/// Errors no retry will fix: a watch that hits one ends (spec §10.3).
const FINAL_CODES: [ErrorCode; 5] =
    [ErrorCode::NotFound, ErrorCode::Forbidden, ErrorCode::Unauthorized, ErrorCode::LoginFailed, ErrorCode::BadRequest];

/// Timings of the socket. The defaults are spec §10.3's; change them only in tests.
#[derive(Debug, Clone)]
pub struct StreamOptions {
    /// No frame at all for this long (the server's heartbeat comes every 20 s) means the
    /// socket is dead: close it and reconnect. Zero turns it off. Default 60 s.
    pub idle_timeout: Duration,
    /// A call over the socket fails with `Timeout` after this long. Default 60 s.
    pub call_timeout: Duration,
    /// Full jitter from here, doubling. Default 0.5 s.
    pub backoff_base: Duration,
    /// ... up to here. Default 30 s.
    pub backoff_cap: Duration,
}

impl Default for StreamOptions {
    fn default() -> Self {
        Self {
            idle_timeout: Duration::from_secs(60),
            call_timeout: Duration::from_secs(60),
            backoff_base: Duration::from_millis(500),
            backoff_cap: Duration::from_secs(30),
        }
    }
}

/// Full jitter: a random wait between zero and `base * 2^(attempt-1)`, capped.
fn backoff(attempt: u32, opts: &StreamOptions) -> Duration {
    let ceiling = (opts.backoff_base.as_secs_f64() * 2f64.powi(attempt.saturating_sub(1).min(16) as i32)).min(opts.backoff_cap.as_secs_f64());
    Duration::from_secs_f64(rand::random::<f64>() * ceiling)
}

#[derive(Clone, Debug, PartialEq)]
enum State {
    Connecting,
    Ready,
    Rejected(String),
    Closed,
}

/// What the client wants to hear from the socket, for its accounts' state (spec §10.4).
#[derive(Clone)]
pub(crate) struct Hooks {
    pub socket: Arc<dyn Fn(bool) + Send + Sync>,
    pub account_state: Arc<dyn Fn(&str, &str) + Send + Sync>,
}

impl Hooks {
    fn none() -> Self {
        Self { socket: Arc::new(|_| {}), account_state: Arc::new(|_, _| {}) }
    }
}

/// Who listens to one watched stream.
#[derive(Clone)]
pub(crate) struct Watcher {
    pub data: Arc<dyn Fn(Vec<Value>) + Send + Sync>,
    /// The stream ended for good (`stream.end`, or a final error on resubscribe).
    pub end: Arc<dyn Fn(String) + Send + Sync>,
    /// Subscribed again after a reconnect: whatever happened while it was down was not seen.
    pub restored: Arc<dyn Fn() + Send + Sync>,
}

struct Watch {
    account_id: String,
    stream: StreamName,
    params: Value,
    watchers: Vec<(u64, Watcher)>,
}

struct Inner {
    token: String,
    url: String,
    opts: StreamOptions,
    hooks: Hooks,
    outbox: Mutex<Option<mpsc::UnboundedSender<Message>>>,
    pending: Mutex<HashMap<u64, oneshot::Sender<Result<Value>>>>,
    watching: Mutex<HashMap<String, Watch>>,
    next_id: AtomicU64,
    next_watcher: AtomicU64,
    closed: watch::Sender<bool>,
    /// Restoring subscriptions is for reconnects; on the first connect, `watch` is subscribing already.
    connected_before: AtomicBool,
    state: watch::Sender<State>,
}

/// One socket, any number of watched streams. Cheap to clone.
#[derive(Clone)]
pub struct OrderFillStream {
    inner: Arc<Inner>,
}

/// Updates for one watched stream, in batches.
pub struct Subscription {
    rx: mpsc::UnboundedReceiver<Vec<Value>>,
    key: String,
    watcher: u64,
    stream: OrderFillStream,
}

impl Subscription {
    /// The next batch, as `Position`, `Order`, `Execution`, `AccountSnapshot` or `Quote`
    /// to match the stream. None once the stream is closed or ended.
    pub async fn next<T: DeserializeOwned>(&mut self) -> Option<Result<Vec<T>>> {
        let items = self.rx.recv().await?;
        Some(
            items
                .into_iter()
                .map(|item| serde_json::from_value(item).map_err(|e| Error::network(format!("unexpected stream item: {e}"))))
                .collect(),
        )
    }

    /// Stop this subscription. Closing the whole stream also stops it.
    pub async fn stop(self) -> Result<()> {
        self.stream.unwatch(&self.key, self.watcher).await;
        Ok(())
    }
}

impl OrderFillStream {
    /// Open the socket and wait until the server accepts the token.
    pub async fn open(token: impl Into<String>, url: impl Into<String>) -> Result<Self> {
        Self::open_with(token, url, StreamOptions::default()).await
    }

    /// `open` with other timings.
    pub async fn open_with(token: impl Into<String>, url: impl Into<String>, opts: StreamOptions) -> Result<Self> {
        let stream = Self::start(token.into(), url.into(), opts, Hooks::none());
        stream.ready().await?;
        Ok(stream)
    }

    /// Start connecting in the background and return at once.
    pub(crate) fn start(token: String, url: String, opts: StreamOptions, hooks: Hooks) -> Self {
        let stream = Self {
            inner: Arc::new(Inner {
                token,
                url,
                opts,
                hooks,
                outbox: Mutex::new(None),
                pending: Mutex::new(HashMap::new()),
                watching: Mutex::new(HashMap::new()),
                next_id: AtomicU64::new(1),
                next_watcher: AtomicU64::new(1),
                closed: watch::channel(false).0,
                connected_before: AtomicBool::new(false),
                state: watch::channel(State::Connecting).0,
            }),
        };
        tokio::spawn(run(stream.inner.clone()));
        stream
    }

    /// Connected and authenticated right now: a call would go straight out.
    pub(crate) fn is_open(&self) -> bool {
        *self.inner.state.borrow() == State::Ready
    }

    async fn ready(&self) -> Result<()> {
        let mut state = self.inner.state.subscribe();
        loop {
            match state.borrow_and_update().clone() {
                State::Ready => return Ok(()),
                State::Rejected(message) => return Err(Error::new(ErrorCode::Unauthorized, message, 401)),
                State::Closed => return Err(Error::closed()),
                State::Connecting => {}
            }
            if state.changed().await.is_err() {
                return Err(Error::closed());
            }
        }
    }

    /// Any JSON-RPC method the socket exposes, for when you want one round trip. Fails
    /// with `Timeout` when the socket is down or silent for longer than `call_timeout`.
    pub async fn call(&self, method: &str, params: Value) -> Result<Value> {
        let limit = self.inner.opts.call_timeout;
        let deadline = Instant::now() + limit;
        let timed_out = || Error::new(ErrorCode::Timeout, format!("{method} had no answer"), 0);
        match timeout(limit, self.ready()).await {
            Ok(ready) => ready?,
            Err(_) => return Err(timed_out()),
        }
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        self.inner.pending.lock().unwrap().insert(id, tx);
        let frame = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
        let sent = self.inner.outbox.lock().unwrap().as_ref().map(|out| out.send(Message::Text(frame.to_string())).is_ok());
        if sent != Some(true) {
            self.inner.pending.lock().unwrap().remove(&id);
            return Err(Error::network("not connected"));
        }
        match tokio::time::timeout_at(deadline, rx).await {
            Ok(answer) => answer.unwrap_or_else(|_| Err(Error::network("connection closed"))),
            Err(_) => {
                self.inner.pending.lock().unwrap().remove(&id);
                Err(timed_out())
            }
        }
    }

    /// Watch one stream on one account. `Ticks` needs `symbol`; `interval_ms`
    /// throttles a stream that supports it.
    pub async fn watch(
        &self,
        account_id: &str,
        stream: StreamName,
        symbol: Option<&str>,
        interval_ms: Option<u64>,
    ) -> Result<Subscription> {
        if stream == StreamName::Ticks && symbol.is_none() {
            return Err(Error::new(ErrorCode::BadRequest, "the ticks stream needs a symbol", 400));
        }
        let mut params = serde_json::Map::new();
        if let Some(symbol) = symbol {
            params.insert("symbol".into(), json!(symbol));
        }
        if let Some(interval) = interval_ms {
            params.insert("intervalMs".into(), json!(interval));
        }
        let (sink, rx) = mpsc::unbounded_channel();
        let watcher = Watcher {
            data: Arc::new(move |items| {
                let _ = sink.send(items);
            }),
            end: Arc::new(|_| {}), // the watch is dropped, which closes the channel
            restored: Arc::new(|| {}),
        };
        let (key, id) = self.subscribe(account_id, stream, Value::Object(params), watcher).await?;
        Ok(Subscription { rx, key, watcher: id, stream: self.clone() })
    }

    /// The server names a subscription the same way, so updates route back here.
    fn key(account_id: &str, stream: StreamName, params: &Value) -> String {
        match params["symbol"].as_str() {
            Some(symbol) => format!("{account_id}:{}:{symbol}", stream.as_str()),
            None => format!("{account_id}:{}", stream.as_str()),
        }
    }

    /// Watch a stream. The watcher is registered before the call goes out, so an update that
    /// arrives in that window is not dropped. The same stream twice shares one subscription.
    pub(crate) async fn subscribe(&self, account_id: &str, stream: StreamName, params: Value, watcher: Watcher) -> Result<(String, u64)> {
        let key = Self::key(account_id, stream, &params);
        let id = self.inner.next_watcher.fetch_add(1, Ordering::Relaxed);
        let first = {
            let mut watching = self.inner.watching.lock().unwrap();
            match watching.get_mut(&key) {
                Some(existing) => {
                    existing.watchers.push((id, watcher));
                    false
                }
                None => {
                    watching.insert(key.clone(), Watch { account_id: account_id.into(), stream, params: params.clone(), watchers: vec![(id, watcher)] });
                    true
                }
            }
        };
        if first {
            let call = json!({ "accountId": account_id, "stream": stream.as_str(), "params": params });
            if let Err(error) = self.call("subscribe", call).await {
                self.inner.watching.lock().unwrap().remove(&key);
                return Err(error);
            }
        }
        Ok((key, id))
    }

    /// Stop one watcher; the last one off unsubscribes.
    pub(crate) async fn unwatch(&self, key: &str, watcher: u64) {
        if !self.detach(key, watcher) {
            return;
        }
        if self.inner.outbox.lock().unwrap().is_some() && *self.inner.state.borrow() == State::Ready {
            let _ = self.call("unsubscribe", json!({ "subscription": key })).await;
        }
    }

    /// Remove a watcher without telling the server. True when it was the last on its stream.
    pub(crate) fn detach(&self, key: &str, watcher: u64) -> bool {
        let mut watching = self.inner.watching.lock().unwrap();
        let Some(watch) = watching.get_mut(key) else { return false };
        watch.watchers.retain(|(id, _)| *id != watcher);
        if watch.watchers.is_empty() {
            watching.remove(key);
            return true;
        }
        false
    }

    /// Subscribe a live watch again from scratch (a tick feed gone silent while its account
    /// is up). Its watchers stay; the server's first batch after it is the current state.
    pub(crate) async fn resubscribe(&self, key: &str) -> Result<()> {
        let call = {
            let watching = self.inner.watching.lock().unwrap();
            let Some(w) = watching.get(key) else { return Ok(()) };
            json!({ "accountId": w.account_id, "stream": w.stream.as_str(), "params": w.params })
        };
        let _ = self.call("unsubscribe", json!({ "subscription": key })).await;
        self.call("subscribe", call).await.map(|_| ())
    }

    /// Stop, and stop reconnecting: a pending reconnect is cancelled too.
    pub fn close(&self) {
        let inner = &self.inner;
        let _ = inner.closed.send(true);
        inner.state.send_replace(State::Closed);
        inner.watching.lock().unwrap().clear();
        if let Some(out) = inner.outbox.lock().unwrap().take() {
            let _ = out.send(Message::Close(None));
        }
        for (_, waiting) in inner.pending.lock().unwrap().drain() {
            let _ = waiting.send(Err(Error::closed()));
        }
    }
}

fn ended(inner: &Inner, key: &str, reason: &str) {
    let removed = inner.watching.lock().unwrap().remove(key);
    for (_, watcher) in removed.into_iter().flat_map(|w| w.watchers) {
        (watcher.end)(reason.to_string());
    }
}

async fn run(inner: Arc<Inner>) {
    let mut closed = inner.closed.subscribe();
    let mut attempt: u32 = 0;
    loop {
        if *closed.borrow() {
            break;
        }
        // The token goes in the first message, never the URL, which proxies log.
        let url = inner.url.clone();
        let connection = tokio::select! {
            connection = tokio_tungstenite::connect_async(url) => connection.ok(),
            _ = closed.changed() => break,
        };
        if let Some((socket, _)) = connection {
            let (mut write, mut read) = socket.split();
            let (out, mut outbox) = mpsc::unbounded_channel::<Message>();
            let auth = serde_json::json!({ "jsonrpc": "2.0", "method": "auth", "params": { "token": inner.token } });
            let _ = out.send(Message::Text(auth.to_string()));
            *inner.outbox.lock().unwrap() = Some(out);
            let writer = tokio::spawn(async move {
                while let Some(message) = outbox.recv().await {
                    let last = matches!(message, Message::Close(_));
                    if write.send(message).await.is_err() || last {
                        break;
                    }
                }
                let _ = write.close().await;
            });
            let idle = if inner.opts.idle_timeout.is_zero() { Duration::from_secs(86_400 * 365) } else { inner.opts.idle_timeout };

            loop {
                // Hearing nothing at all means the socket is dead without knowing it. The
                // server's heartbeat means a quiet market still counts as hearing something.
                let next = tokio::select! {
                    next = timeout(idle, read.next()) => next,
                    _ = closed.changed() => break,
                };
                let message = match next {
                    Ok(Some(Ok(message))) => message,
                    _ => break, // idle, closed by the server, or a read error
                };
                let Message::Text(text) = message else {
                    if matches!(message, Message::Close(_)) {
                        break;
                    }
                    continue;
                };
                let Ok(frame) = serde_json::from_str::<Value>(&text) else { continue };
                match frame["method"].as_str() {
                    Some("connection.ready") => {
                        attempt = 0;
                        inner.state.send_replace(State::Ready);
                        (inner.hooks.socket)(true);
                        if inner.connected_before.swap(true, Ordering::Relaxed) {
                            let keys: Vec<String> = inner.watching.lock().unwrap().keys().cloned().collect();
                            for key in keys {
                                tokio::spawn(restore(inner.clone(), key));
                            }
                        }
                    }
                    Some("connection.rejected") => {
                        // A bad token will not fix itself: stop retrying and say why.
                        let message = frame["params"]["message"].as_str().unwrap_or("rejected").to_string();
                        inner.state.send_replace(State::Rejected(message));
                        break;
                    }
                    Some("stream.data") => {
                        let key = frame["params"]["subscription"].as_str().unwrap_or_default();
                        let watchers: Vec<Watcher> = inner
                            .watching
                            .lock()
                            .unwrap()
                            .get(key)
                            .map(|w| w.watchers.iter().map(|(_, w)| w.clone()).collect())
                            .unwrap_or_default();
                        let items = frame["params"]["items"].as_array().cloned().unwrap_or_default();
                        for watcher in watchers {
                            (watcher.data)(items.clone());
                        }
                    }
                    Some("stream.end") => {
                        let key = frame["params"]["subscription"].as_str().unwrap_or_default();
                        ended(&inner, key, frame["params"]["reason"].as_str().unwrap_or("ended"));
                    }
                    Some("account.status") => {
                        let account = frame["params"]["accountId"].as_str().unwrap_or_default();
                        (inner.hooks.account_state)(account, frame["params"]["state"].as_str().unwrap_or_default());
                    }
                    Some(_) => {} // heartbeat, and notifications this version does not know
                    None => answer(&inner, &frame),
                }
            }

            if !*closed.borrow() {
                writer.abort(); // a closed client's writer finishes the close handshake itself
            }
            *inner.outbox.lock().unwrap() = None;
            for (_, waiting) in inner.pending.lock().unwrap().drain() {
                let _ = waiting.send(Err(Error::network("connection closed")));
            }
            if matches!(*inner.state.borrow(), State::Rejected(_)) {
                break;
            }
            if !*closed.borrow() {
                inner.state.send_replace(State::Connecting);
                (inner.hooks.socket)(false);
            }
        }
        if *closed.borrow() {
            break;
        }
        attempt += 1;
        tokio::select! {
            _ = sleep(backoff(attempt, &inner.opts)) => {}
            _ = closed.changed() => break,
        }
    }
}

fn answer(inner: &Inner, frame: &Value) {
    let Some(id) = frame["id"].as_u64() else { return };
    let Some(waiting) = inner.pending.lock().unwrap().remove(&id) else { return };
    let outcome = if frame["error"].is_null() {
        Ok(frame["result"].clone())
    } else {
        let data = &frame["error"]["data"];
        Err(Error {
            code: ErrorCode::parse(data["error"].as_str().unwrap_or("internal")),
            message: frame["error"]["message"].as_str().unwrap_or("call failed").to_string(),
            status: data["status"].as_u64().unwrap_or(0) as u16,
            details: data.get("details").cloned().filter(|d| !d.is_null()),
            request_id: None,
        })
    };
    let _ = waiting.send(outcome);
}

/// Subscribe one watch again after a reconnect. A failure a retry can fix is retried on the
/// reconnect schedule; only a final one ends the watch. (Ending on any failure would turn a
/// slow engine restart into a watch that never comes back.)
async fn restore(inner: Arc<Inner>, key: String) {
    let stream = OrderFillStream { inner: inner.clone() };
    let mut closed = inner.closed.subscribe();
    let mut attempt = 0;
    loop {
        let call = {
            let watching = inner.watching.lock().unwrap();
            let Some(w) = watching.get(&key) else { return };
            json!({ "accountId": w.account_id, "stream": w.stream.as_str(), "params": w.params })
        };
        match stream.call("subscribe", call).await {
            Ok(_) => {
                let watchers: Vec<Watcher> =
                    inner.watching.lock().unwrap().get(&key).map(|w| w.watchers.iter().map(|(_, w)| w.clone()).collect()).unwrap_or_default();
                for watcher in watchers {
                    (watcher.restored)();
                }
                return;
            }
            Err(error) if FINAL_CODES.contains(&error.code) => return ended(&inner, &key, error.code.as_str()),
            // The socket dropped again, or the client closed: the next ready restores everything.
            Err(error) if matches!(error.code, ErrorCode::Network | ErrorCode::Closed) => return,
            Err(_) => {
                attempt += 1;
                tokio::select! {
                    _ = sleep(backoff(attempt, &inner.opts)) => {}
                    _ = closed.changed() => return,
                }
            }
        }
    }
}
