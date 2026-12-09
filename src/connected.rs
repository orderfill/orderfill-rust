//! What `client.connect()` returns: one trading account, ready to trade, with its live
//! feeds (spec §10).
//!
//! ```no_run
//! # async fn run(client: orderfill::OrderFill) -> orderfill::Result<()> {
//! # use orderfill::*;
//! let account = client.connect(Connect::new("12345", "password", "Exness-MT5Trial9")).await?;
//! account.place_order(&PlaceOrder::market("EURUSD", Side::Buy, 0.01), None).await?;
//! let mut ticks = account.ticks("EURUSD").await?;
//! while let Some(tick) = ticks.next().await {
//!     println!("{}", tick.bid);
//! }
//! # Ok(()) }
//! ```
//!
//! Every feed rides the client's one socket, which reconnects and resubscribes by itself;
//! a feed only ends when you stop it or the account cannot trade any more.

use std::collections::{HashSet, VecDeque};
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};

use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use tokio::sync::{watch, Notify};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::client::{AccountHandle, OrderFill};
use crate::error::{Error, ErrorCode, Result};
use crate::stream::{OrderFillStream, Watcher};
use crate::types::*;

/// What a connected account is doing (spec §10.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccountState {
    Connecting,
    Ready,
    /// The engine is reconnecting to the broker.
    Degraded,
    /// The SDK's own connection is down.
    Reconnecting,
    /// A tick feed went silent while the account was ready; it was subscribed again.
    Stale,
    Failed,
}

impl AccountState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Connecting => "connecting",
            Self::Ready => "ready",
            Self::Degraded => "degraded",
            Self::Reconnecting => "reconnecting",
            Self::Stale => "stale",
            Self::Failed => "failed",
        }
    }
}

/// Options for a tick feed.
#[derive(Debug, Clone)]
pub struct TickOptions {
    /// Keep only the newest unread tick while you are busy (default). False keeps every one, up to 1 000.
    pub latest: bool,
    /// Throttle: at most one update per this many ms.
    pub interval_ms: Option<u64>,
}

impl Default for TickOptions {
    fn default() -> Self {
        Self { latest: true, interval_ms: None }
    }
}

const BUFFER_LIMIT: usize = 1_000;

/// The shared half of a connected account: the socket and the engine tell it things.
pub(crate) struct AccountCore {
    id: String,
    client: OrderFill,
    state: watch::Sender<AccountState>,
    engine: Mutex<String>,
    feeds: Mutex<Vec<Weak<Ctl>>>,
}

impl AccountCore {
    pub(crate) fn id(&self) -> &str {
        &self.id
    }

    fn from_engine(&self) -> AccountState {
        match self.engine.lock().unwrap().as_str() {
            "READY" => AccountState::Ready,
            "FAILED" | "EVICTED" => AccountState::Failed,
            _ => AccountState::Degraded,
        }
    }

    fn set(&self, state: AccountState) {
        self.state.send_if_modified(|current| {
            let changed = *current != state;
            *current = state;
            changed
        });
    }

    /// The socket went down (reconnecting) or came back (ready).
    pub(crate) fn socket_state(&self, up: bool) {
        self.set(if up { self.from_engine() } else { AccountState::Reconnecting });
    }

    /// The engine session behind this account changed state.
    pub(crate) fn engine_state(&self, state: &str) {
        *self.engine.lock().unwrap() = state.to_string();
        self.set(self.from_engine());
    }

    /// `connect` finished waiting.
    pub(crate) fn mark_ready(&self) {
        self.set(AccountState::Ready);
    }

    pub(crate) fn forget(self: &Arc<Self>, client: &OrderFill) {
        client.forget_account(self);
    }

    pub(crate) async fn stop_feeds(&self) {
        let feeds: Vec<_> = self.feeds.lock().unwrap().drain(..).filter_map(|f| f.upgrade()).collect();
        for feed in feeds {
            feed.stop().await;
        }
    }
}

/// One feed's life, apart from what it carries.
struct Ctl {
    ended: AtomicBool,
    notify: Notify,
    stale: Mutex<Option<JoinHandle<()>>>,
    /// Where this feed is subscribed: the socket, its key, and its watcher id.
    sub: Mutex<Option<(OrderFillStream, String, u64)>>,
}

impl Ctl {
    /// End the feed. Returns its subscription the first time, for the caller to release.
    fn finish(&self) -> Option<(OrderFillStream, String, u64)> {
        self.ended.store(true, Ordering::SeqCst);
        if let Some(task) = self.stale.lock().unwrap().take() {
            task.abort();
        }
        self.notify.notify_waiters();
        self.sub.lock().unwrap().take()
    }

    async fn stop(&self) {
        if let Some((stream, key, watcher)) = self.finish() {
            stream.unwatch(&key, watcher).await;
        }
    }
}

/// One live stream: `while let Some(item) = feed.next().await`. Positions and orders feeds
/// yield the whole open set per update (`Vec<Position>`); the others yield one item.
/// Dropping a feed or calling [`Feed::stop`] ends it.
pub struct Feed<T> {
    ctl: Arc<Ctl>,
    queue: Arc<Mutex<VecDeque<T>>>,
}

impl<T> Feed<T> {
    /// The next update, or None once the feed has stopped or ended for good (`stream.end`).
    pub async fn next(&mut self) -> Option<T> {
        loop {
            let notified = self.ctl.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable(); // before the checks, so a delivery in between is not missed
            if let Some(item) = self.queue.lock().unwrap().pop_front() {
                return Some(item);
            }
            if self.ctl.ended.load(Ordering::SeqCst) {
                return None;
            }
            notified.await;
        }
    }

    /// End the feed; a loop over it finishes once what is queued is read.
    pub async fn stop(&self) {
        self.ctl.stop().await;
    }

    pub fn ended(&self) -> bool {
        self.ctl.ended.load(Ordering::SeqCst)
    }
}

impl<T> Drop for Feed<T> {
    fn drop(&mut self) {
        if let Some((stream, key, watcher)) = self.ctl.finish() {
            stream.detach(&key, watcher);
        }
    }
}

/// One trading account, connected: every [`AccountHandle`] call (it derefs to one), its live
/// feeds, and its state. Cheap to clone.
#[derive(Clone)]
pub struct ConnectedAccount {
    handle: AccountHandle,
    core: Arc<AccountCore>,
    pub(crate) account: Account,
    notice: Option<String>,
    created: bool,
}

impl Deref for ConnectedAccount {
    type Target = AccountHandle;
    fn deref(&self) -> &AccountHandle {
        &self.handle
    }
}

impl ConnectedAccount {
    pub(crate) fn new(client: OrderFill, added: ConnectResult) -> Self {
        let core = Arc::new(AccountCore {
            id: added.account.id.clone(),
            client: client.clone(),
            state: watch::channel(AccountState::Connecting).0,
            engine: Mutex::new("READY".into()),
            feeds: Mutex::new(Vec::new()),
        });
        let mut handle = client.account(added.account.id.clone());
        handle.socket = client.uses_socket();
        Self { handle, core, account: added.account, notice: added.notice, created: added.created }
    }

    pub(crate) fn core(&self) -> Arc<AccountCore> {
        self.core.clone()
    }

    /// The account as stored: login, server, label, status.
    pub fn account(&self) -> &Account {
        &self.account
    }

    /// Set when the account was saved but cannot connect yet; show it to whoever is waiting.
    pub fn notice(&self) -> Option<&str> {
        self.notice.as_deref()
    }

    /// False when this login was already added, and this is the same account again.
    pub fn created(&self) -> bool {
        self.created
    }

    /// The account's state now.
    pub fn state(&self) -> AccountState {
        *self.core.state.borrow()
    }

    /// Changes of state (spec §10.4); `changed().await` on the receiver waits for the next.
    pub fn watch_state(&self) -> watch::Receiver<AccountState> {
        self.core.state.subscribe()
    }

    /// Live prices for one symbol, canonical or the broker's own name. Keeps only the newest
    /// unread tick; see [`ConnectedAccount::ticks_with`].
    pub async fn ticks(&self, symbol: &str) -> Result<Feed<Quote>> {
        self.ticks_with(symbol, TickOptions::default()).await
    }

    pub async fn ticks_with(&self, symbol: &str, options: TickOptions) -> Result<Feed<Quote>> {
        let mut params = json!({ "symbol": symbol });
        if let Some(interval) = options.interval_ms {
            params["intervalMs"] = json!(interval);
        }
        self.stream_feed(StreamName::Ticks, params, options.latest).await
    }

    /// Live positions, orders, fills or balance. `T` is what the stream carries: `Vec<Position>`
    /// for `Positions`, `Vec<Order>` for `Orders`, `Execution` for `Executions`, `AccountSnapshot`
    /// for `Account`. (`Ticks` has [`ConnectedAccount::ticks`].)
    pub async fn stream<T: DeserializeOwned + Send + 'static>(&self, name: StreamName) -> Result<Feed<T>> {
        if name == StreamName::Ticks {
            return Err(Error::new(ErrorCode::BadRequest, "use ticks(symbol) for the ticks stream", 400));
        }
        self.stream_feed(name, json!({}), false).await
    }

    pub async fn positions_feed(&self) -> Result<Feed<Vec<Position>>> {
        self.stream(StreamName::Positions).await
    }

    pub async fn orders_feed(&self) -> Result<Feed<Vec<Order>>> {
        self.stream(StreamName::Orders).await
    }

    pub async fn executions_feed(&self) -> Result<Feed<Execution>> {
        self.stream(StreamName::Executions).await
    }

    pub async fn account_feed(&self) -> Result<Feed<AccountSnapshot>> {
        self.stream(StreamName::Account).await
    }

    /// Stop this account's feeds. The account stays connected on OrderFill's side.
    pub async fn close(&self) {
        self.core.stop_feeds().await;
        self.core.forget(&self.core.client);
    }

    async fn stream_feed<T: DeserializeOwned + Send + 'static>(&self, name: StreamName, params: Value, latest: bool) -> Result<Feed<T>> {
        let core = self.core.clone();
        let stream = core.client.socket()?;
        let ctl = Arc::new(Ctl { ended: AtomicBool::new(false), notify: Notify::new(), stale: Mutex::new(None), sub: Mutex::new(None) });
        let queue: Arc<Mutex<VecDeque<T>>> = Arc::default();
        let whole = matches!(name, StreamName::Positions | StreamName::Orders);
        let last_heard = Arc::new(Mutex::new(Instant::now()));
        let silent = Arc::new(AtomicBool::new(false));
        let seen: Arc<Mutex<(HashSet<String>, i64)>> = Arc::default(); // fill ids, newest fill's time

        let push = {
            let (ctl, queue, last_heard, silent, core, seen) = (ctl.clone(), queue.clone(), last_heard.clone(), silent.clone(), core.clone(), seen.clone());
            Arc::new(move |mut items: Vec<Value>| {
                if ctl.ended.load(Ordering::SeqCst) {
                    return;
                }
                *last_heard.lock().unwrap() = Instant::now();
                if silent.swap(false, Ordering::SeqCst) && *core.state.borrow() == AccountState::Stale {
                    core.set(core.from_engine());
                }
                if name == StreamName::Executions {
                    let mut seen = seen.lock().unwrap();
                    items.retain(|e| match e["id"].as_str() {
                        Some(id) => {
                            seen.1 = seen.1.max(e["at"].as_i64().unwrap_or(0));
                            seen.0.insert(id.to_string())
                        }
                        None => true,
                    });
                    if seen.0.len() > 5_000 {
                        seen.0.clear();
                    }
                }
                // Positions and orders are one update per batch (the batch IS the open set).
                let batches: Vec<Value> = if whole { vec![Value::Array(items)] } else { items };
                let mut queue = queue.lock().unwrap();
                for batch in batches {
                    let Ok(item) = serde_json::from_value::<T>(batch) else { continue };
                    if latest {
                        queue.clear();
                    }
                    queue.push_back(item);
                    if queue.len() > BUFFER_LIMIT {
                        queue.pop_front();
                    }
                }
                drop(queue);
                ctl.notify.notify_waiters();
            })
        };

        let watcher = Watcher {
            data: push.clone(),
            end: {
                let ctl = ctl.clone();
                Arc::new(move |_reason| {
                    ctl.finish(); // the socket already forgot this watch
                })
            },
            restored: {
                let (last_heard, core, seen, push) = (last_heard.clone(), core.clone(), seen.clone(), push.clone());
                Arc::new(move || {
                    *last_heard.lock().unwrap() = Instant::now();
                    // Fills while the connection was down were never pushed: read them.
                    if name == StreamName::Executions {
                        let (core, seen, push) = (core.clone(), seen.clone(), push.clone());
                        tokio::spawn(async move {
                            let last = seen.lock().unwrap().1;
                            let from = if last > 0 { last } else { now_ms() - 3_600_000 };
                            let range = Range { from: Some(from.to_string()), to: None };
                            if let Ok(missed) = core.client.account(core.id.clone()).executions(&range).await {
                                push(missed.iter().filter_map(|e| serde_json::to_value(e).ok()).collect());
                            }
                        });
                    }
                })
            },
        };

        let (key, watcher_id) = stream.subscribe(&self.account.id, name, params, watcher).await?;
        if ctl.ended.load(Ordering::SeqCst) {
            stream.detach(&key, watcher_id); // ended while subscribing
        } else {
            *ctl.sub.lock().unwrap() = Some((stream.clone(), key.clone(), watcher_id));
        }

        // A silent tick feed while the account is up is subscribed again, once per window.
        let window = core.client.stale_window();
        if name == StreamName::Ticks && !window.is_zero() {
            let task = tokio::spawn({
                let (ctl, core, stream) = (ctl.clone(), core.clone(), stream.clone());
                async move {
                    loop {
                        let quiet = last_heard.lock().unwrap().elapsed();
                        if quiet < window {
                            tokio::time::sleep(window - quiet).await;
                            continue;
                        }
                        if ctl.ended.load(Ordering::SeqCst) {
                            return;
                        }
                        let state = *core.state.borrow();
                        if state == AccountState::Ready || state == AccountState::Stale {
                            silent.store(true, Ordering::SeqCst);
                            core.set(AccountState::Stale);
                            let _ = stream.resubscribe(&key).await;
                        }
                        *last_heard.lock().unwrap() = Instant::now();
                    }
                }
            });
            *ctl.stale.lock().unwrap() = Some(task);
        }

        let mut feeds = core.feeds.lock().unwrap();
        feeds.retain(|f| f.upgrade().is_some_and(|f| !f.ended.load(Ordering::SeqCst)));
        feeds.push(Arc::downgrade(&ctl));
        drop(feeds);
        Ok(Feed { ctl, queue })
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64)
}
