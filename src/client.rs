//! The REST client.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use reqwest::Method;
use serde::de::DeserializeOwned;
use serde_json::{json, Value};

use crate::error::{Error, ErrorCode, Result};
use crate::connected::{AccountCore, ConnectedAccount};
use crate::stream::{Hooks, OrderFillStream, StreamOptions};
use crate::types::*;

pub const DEFAULT_BASE_URL: &str = "https://api.orderfill.trade/v1";

/// Percent-encode one path segment: account ids are safe, symbols often are not
/// (`Volatility 75 Index`).
fn segment(value: &str) -> String {
    value
        .bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => (b as char).to_string(),
            _ => format!("%{b:02X}"),
        })
        .collect()
}

/// Full jitter from 250 ms, so retries from many clients spread out instead of synchronising.
fn backoff(attempt: u32) -> Duration {
    let ceiling = (250.0 * 2f64.powi(attempt as i32)).min(8_000.0);
    Duration::from_millis((rand::random::<f64>() * ceiling) as u64)
}

fn key_or_new(key: Option<&str>) -> String {
    key.map_or_else(|| uuid::Uuid::new_v4().to_string(), String::from)
}

/// The set fields of a JSON object, so an omitted change is not sent as null.
fn body_of(request: &Request<'_>) -> Value {
    request.body.clone().unwrap_or_else(|| json!({}))
}

fn with_ticket(ticket: &str, mut changes: Value) -> Value {
    changes["ticket"] = json!(ticket);
    changes
}

fn present(body: Value) -> Value {
    match body {
        Value::Object(map) => Value::Object(map.into_iter().filter(|(_, v)| !v.is_null()).collect()),
        other => other,
    }
}

#[derive(Default)]
struct Request<'a> {
    body: Option<Value>,
    query: Vec<(&'a str, String)>,
    idempotency_key: Option<String>,
}

/// A client for one credential: an API key (`of_live_…`) or a signed-in session token.
///
/// Cheap to clone; clones share one connection pool.
#[derive(Clone)]
pub struct OrderFill {
    http: reqwest::Client,
    token: String,
    base_url: String,
    max_retries: u32,
    stream_url: Option<String>,
    stream_options: StreamOptions,
    stale_after: Duration,
    transport: TradeTransport,
    shared: Arc<Shared>,
}

/// How a connected account sends its trading calls.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TradeTransport {
    /// Over the open socket when there is one, REST otherwise or when the socket fails (default).
    #[default]
    Auto,
    /// Always REST; `connect` opens no socket.
    Rest,
}

/// What every clone of a client shares: the one socket, and the accounts connected through it.
#[derive(Default)]
struct Shared {
    stream: Mutex<Option<OrderFillStream>>,
    accounts: Mutex<Vec<Arc<AccountCore>>>,
    closed: AtomicBool,
}

impl OrderFill {
    /// A client for the hosted API.
    pub fn new(token: impl Into<String>) -> Self {
        Self::with_base_url(token, DEFAULT_BASE_URL)
    }

    /// A client for another deployment.
    pub fn with_base_url(token: impl Into<String>, base_url: impl Into<String>) -> Self {
        let http = reqwest::Client::builder()
            // The first request against an account starts its terminal: 20–40 seconds.
            .timeout(Duration::from_secs(90))
            .connect_timeout(Duration::from_secs(10))
            .build()
            .expect("a TLS backend is compiled in");
        Self {
            http,
            token: token.into(),
            base_url: base_url.into().trim_end_matches('/').to_string(),
            max_retries: 2,
            stream_url: None,
            stream_options: StreamOptions::default(),
            stale_after: Duration::from_secs(60),
            transport: TradeTransport::Auto,
            shared: Arc::default(),
        }
    }

    /// The socket's address. Default: the base URL with `http` turned into `ws`, plus `/ws`.
    pub fn stream_url(mut self, url: impl Into<String>) -> Self {
        self.stream_url = Some(url.into());
        self
    }

    /// The socket's timings (idle timeout, call timeout, reconnect backoff). The defaults are spec §10.3's.
    pub fn stream_options(mut self, options: StreamOptions) -> Self {
        self.stream_options = options;
        self
    }

    /// A tick feed silent this long while its account is ready is subscribed again. Default 60 s.
    pub fn stale_after(mut self, after: Duration) -> Self {
        self.stale_after = after;
        self
    }

    /// Where a connected account's trading calls go. Default `TradeTransport::Auto`.
    pub fn transport(mut self, transport: TradeTransport) -> Self {
        self.transport = transport;
        self
    }

    /// How many times to retry what retrying can fix. Default 2.
    pub fn max_retries(mut self, retries: u32) -> Self {
        self.max_retries = retries;
        self
    }

    async fn request<T: DeserializeOwned>(&self, method: Method, path: &str, request: Request<'_>) -> Result<T> {
        let url = format!("{}{}", self.base_url, path);
        let mut last: Option<Error> = None;
        let mut wait: Option<Duration> = None;
        for attempt in 0..=self.max_retries {
            if attempt > 0 {
                // The server's Retry-After beats our own guess when it gives one.
                tokio::time::sleep(wait.take().unwrap_or_else(|| backoff(attempt))).await;
            }
            let mut builder = self
                .http
                .request(method.clone(), &url)
                .bearer_auth(&self.token)
                .header("accept", "application/json")
                .query(&request.query);
            if let Some(key) = &request.idempotency_key {
                builder = builder.header("idempotency-key", key);
            }
            if let Some(body) = &request.body {
                builder = builder.json(body);
            }

            let response = match builder.send().await {
                Ok(response) => response,
                Err(cause) => {
                    last = Some(Error::network(format!("could not reach OrderFill: {cause}")));
                    continue;
                }
            };
            let status = response.status();
            if status.is_success() {
                return response.json::<T>().await.map_err(|e| Error::network(format!("unreadable response: {e}")));
            }

            wait = response
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok()?.parse::<f64>().ok())
                .map(Duration::from_secs_f64);
            let header_id = response.headers().get("x-request-id").and_then(|v| v.to_str().ok()).map(String::from);
            let payload: Value = response.json().await.unwrap_or(Value::Null);
            let error = Error {
                code: ErrorCode::parse(payload["error"].as_str().unwrap_or("internal")),
                message: payload["message"].as_str().map(String::from).unwrap_or_else(|| format!("HTTP {status}")),
                status: status.as_u16(),
                details: payload.get("details").cloned().filter(|d| !d.is_null()),
                request_id: payload["requestId"].as_str().map(String::from).or(header_id),
            };
            if !error.retryable() {
                return Err(error);
            }
            last = Some(error);
        }
        Err(last.unwrap_or_else(|| Error::network("no response")))
    }

    async fn field<T: DeserializeOwned>(&self, method: Method, path: &str, name: &str, request: Request<'_>) -> Result<T> {
        let mut body: Value = self.request(method, path, request).await?;
        serde_json::from_value(body[name].take()).map_err(|e| Error::network(format!("unexpected response: {e}")))
    }

    /// Broker lookup. No key needed.
    pub fn brokers(&self) -> Brokers<'_> {
        Brokers { client: self }
    }

    pub fn team(&self) -> TeamApi<'_> {
        TeamApi { client: self }
    }

    /// Key management. Needs a signed-in session token: a key cannot manage keys.
    pub fn keys(&self) -> Keys<'_> {
        Keys { client: self }
    }

    /// Save a trading account without waiting for it to log in. The same login again is the
    /// same account (`created: false`). Check `notice` on the result: when set, the account
    /// was saved but cannot connect yet, and whoever uses your code needs to be told.
    pub async fn add_account(&self, input: &Connect) -> Result<ConnectResult> {
        let body = serde_json::to_value(input).expect("Connect serialises");
        self.request(Method::POST, "/accounts", Request { body: Some(body), ..Default::default() }).await
    }

    /// Connect a trading account and wait until it can trade (spec §10.1).
    ///
    /// ```no_run
    /// # async fn run(client: orderfill::OrderFill) -> orderfill::Result<()> {
    /// use orderfill::{Connect, PlaceOrder, Side};
    /// let account = client.connect(Connect::new("12345", "password", "Exness-MT5Trial9")).await?;
    /// account.place_order(&PlaceOrder::market("EURUSD", Side::Buy, 0.01), None).await?;
    /// let mut ticks = account.ticks("EURUSD").await?;
    /// while let Some(tick) = ticks.next().await {
    ///     println!("{}", tick.bid);
    /// }
    /// client.close().await;
    /// # Ok(()) }
    /// ```
    ///
    /// The same login again is the same account. Waits for the broker to log the account in
    /// (a cold start takes 20–40 s) and fails at once with `login_failed` if it refuses;
    /// `Connect::wait(false)` skips the wait, `Connect::timeout` bounds it (default 120 s,
    /// then `Timeout`).
    pub async fn connect(&self, input: Connect) -> Result<ConnectedAccount> {
        if self.shared.closed.load(Ordering::Relaxed) {
            return Err(Error::closed());
        }
        let added = self.add_account(&input).await?;
        let mut account = ConnectedAccount::new(self.clone(), added);
        self.shared.accounts.lock().unwrap().push(account.core());
        if self.transport == TradeTransport::Auto {
            // Opened now so the first order already has it; a failure just means REST until it is up.
            let _ = self.socket();
        }
        if input.no_wait {
            return Ok(account);
        }
        let limit = input.timeout.unwrap_or(Duration::from_secs(120));
        let poll = input.poll_interval.unwrap_or(Duration::from_secs(2));
        let deadline = tokio::time::Instant::now() + limit;
        // The last thing the platform said while we waited, for the timeout's message.
        let mut last_said: Option<String> = None;
        loop {
            match account.health().await {
                Ok(health) if health.connected => break,
                Ok(_) => {}
                Err(error) => {
                    // Worth waiting for: a session opening elsewhere, a retryable hiccup, or a
                    // server the platform says it is still searching for. A server it could not
                    // find, or one added under the wrong platform, will not get better by
                    // waiting: say so now.
                    let searching = error.code == ErrorCode::ServerUnknown
                        && error.details.as_ref().and_then(|d| d.get("searching")).and_then(Value::as_bool) == Some(true);
                    let waitable = error.retryable() || error.code == ErrorCode::Conflict || searching;
                    if !waitable {
                        account.core().forget(self);
                        return Err(error);
                    }
                    last_said = Some(error.message.clone());
                }
            }
            if self.shared.closed.load(Ordering::Relaxed) {
                return Err(Error::closed());
            }
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            if left.is_zero() {
                account.core().forget(self);
                let mut error = Error::new(
                    ErrorCode::Timeout,
                    format!("{} on {} did not connect within {} s", input.login, input.server, limit.as_secs()),
                    0,
                );
                error.details = Some(json!({
                    "accountId": account.id(),
                    "hint": last_said.unwrap_or_else(|| "The account did not report as connected in time. Check its status in the dashboard.".to_string()),
                }));
                return Err(error);
            }
            tokio::time::sleep(poll.min(left)).await;
        }
        // The login fills in what only the broker knows (an empty label becomes the account's
        // name), so hand back the account as it is now. A failed re-read keeps what we have.
        if let Ok(fresh) = account.get().await {
            account.account = fresh;
        }
        account.core().mark_ready();
        Ok(account)
    }

    /// The client's one socket, opened by the first feed.
    pub(crate) fn socket(&self) -> Result<OrderFillStream> {
        if self.shared.closed.load(Ordering::Relaxed) {
            return Err(Error::closed());
        }
        let mut slot = self.shared.stream.lock().unwrap();
        if let Some(stream) = slot.as_ref() {
            return Ok(stream.clone());
        }
        let url = self.stream_url.clone().unwrap_or_else(|| format!("{}/ws", self.base_url.replacen("http", "ws", 1)));
        let (up, engine) = (self.shared.clone(), self.shared.clone());
        let hooks = Hooks {
            socket: Arc::new(move |ready| {
                for account in up.accounts.lock().unwrap().iter() {
                    account.socket_state(ready);
                }
            }),
            account_state: Arc::new(move |id, state| {
                for account in engine.accounts.lock().unwrap().iter().filter(|a| a.id() == id) {
                    account.engine_state(state);
                }
            }),
        };
        let stream = OrderFillStream::start(self.token.clone(), url, self.stream_options.clone(), hooks);
        *slot = Some(stream.clone());
        Ok(stream)
    }

    /// The socket, only when it is connected and authenticated right now.
    fn open_socket(&self) -> Option<OrderFillStream> {
        self.shared.stream.lock().unwrap().as_ref().filter(|s| s.is_open()).cloned()
    }

    /// A trading call: over the socket when this account uses it and it is open, else (or when
    /// the socket call fails in a way retrying fixes) over REST with the same idempotency key.
    async fn trade<T: DeserializeOwned>(&self, socket: bool, ws: (&str, Value), method: Method, path: &str, request: Request<'_>) -> Result<T> {
        let (ws_method, params) = ws;
        if socket {
            if let Some(stream) = self.open_socket() {
                match stream.call(ws_method, params).await {
                    Ok(mut body) => {
                        return serde_json::from_value(body["result"].take()).map_err(|e| Error::network(format!("unexpected response: {e}")));
                    }
                    Err(error) if error.retryable() || error.code == ErrorCode::Closed => {}
                    Err(error) => return Err(error),
                }
            }
        }
        let mut body: Value = self.request(method, path, request).await?;
        serde_json::from_value(body["result"].take()).map_err(|e| Error::network(format!("unexpected response: {e}")))
    }

    pub(crate) fn uses_socket(&self) -> bool {
        self.transport == TradeTransport::Auto
    }

    pub(crate) fn stale_window(&self) -> Duration {
        self.stale_after
    }

    pub(crate) fn forget_account(&self, core: &Arc<AccountCore>) {
        self.shared.accounts.lock().unwrap().retain(|a| !Arc::ptr_eq(a, core));
    }

    /// Stop every feed, close the socket, and cancel any pending reconnect.
    pub async fn close(&self) {
        self.shared.closed.store(true, Ordering::Relaxed);
        let accounts: Vec<_> = self.shared.accounts.lock().unwrap().drain(..).collect();
        for account in accounts {
            account.stop_feeds().await;
        }
        if let Some(stream) = self.shared.stream.lock().unwrap().take() {
            stream.close();
        }
    }

    pub async fn accounts(&self) -> Result<Vec<Account>> {
        self.field(Method::GET, "/accounts", "accounts", Request::default()).await
    }

    /// An account by id. Nothing is fetched until you call a method on it.
    pub fn account(&self, id: impl Into<String>) -> AccountHandle {
        AccountHandle { client: self.clone(), id: id.into(), socket: false }
    }

    // ── groups ──────────────────────────────────────────────────────────────

    /// Every group: TradingView groups (one URL, many accounts) and copy groups (a master, copied).
    pub async fn groups(&self) -> Result<Vec<Group>> {
        self.field(Method::GET, "/groups", "groups", Request::default()).await
    }

    pub async fn group(&self, id: &str) -> Result<Group> {
        self.field(Method::GET, &format!("/groups/{}", enc(id)), "group", Request::default()).await
    }

    /// A TradingView group gets its URL at once; a copy group starts copying new trades on the master at once.
    pub async fn create_group(&self, group: &NewGroup) -> Result<Group> {
        let body = serde_json::to_value(group).expect("NewGroup serialises");
        self.field(Method::POST, "/groups", "group", Request { body: Some(body), ..Default::default() }).await
    }

    /// Rename, pause (`state: "paused"`), practice mode. What isn't set is unchanged.
    pub async fn update_group(&self, id: &str, changes: &GroupChanges) -> Result<Group> {
        let body = serde_json::to_value(changes).expect("GroupChanges serialises");
        self.field(Method::PATCH, &format!("/groups/{}", enc(id)), "group", Request { body: Some(body), ..Default::default() }).await
    }

    /// The accounts stay connected and open trades stay open.
    pub async fn delete_group(&self, id: &str) -> Result<()> {
        let _: Value = self.request(Method::DELETE, &format!("/groups/{}", enc(id)), Request::default()).await?;
        Ok(())
    }

    /// Add an account to a group, or change it there: on or off, its lots, its daily loss limit.
    pub async fn set_group_account(&self, group_id: &str, account_id: &str, changes: &GroupAccountChanges) -> Result<Group> {
        let body = serde_json::to_value(changes).expect("GroupAccountChanges serialises");
        let path = format!("/groups/{}/accounts/{}", enc(group_id), enc(account_id));
        self.field(Method::PUT, &path, "group", Request { body: Some(body), ..Default::default() }).await
    }

    pub async fn remove_group_account(&self, group_id: &str, account_id: &str) -> Result<Group> {
        let path = format!("/groups/{}/accounts/{}", enc(group_id), enc(account_id));
        self.field(Method::DELETE, &path, "group", Request::default()).await
    }

    /// Copy from another account, from now on. Copies already open still close with the trade they copied.
    pub async fn set_master(&self, group_id: &str, account_id: &str) -> Result<Group> {
        let path = format!("/groups/{}/master", enc(group_id));
        self.field(Method::PUT, &path, "group", Request { body: Some(json!({ "accountId": account_id })), ..Default::default() }).await
    }

    /// A TradingView group's new URL. The old one stops working at once.
    pub async fn rotate_group_webhook(&self, group_id: &str) -> Result<Group> {
        self.field(Method::POST, &format!("/groups/{}/webhook/rotate", enc(group_id)), "group", Request::default()).await
    }

    pub async fn group_deliveries(&self, group_id: &str) -> Result<Vec<WebhookDelivery>> {
        self.field(Method::GET, &format!("/groups/{}/deliveries", enc(group_id)), "deliveries", Request::default()).await
    }

    /// A copy group's copies: each master trade per account, and what became of it.
    pub async fn copies(&self, group_id: &str) -> Result<Vec<CopiedTrade>> {
        self.field(Method::GET, &format!("/groups/{}/copies", enc(group_id)), "copies", Request::default()).await
    }

    /// What a copy group did, newest first, in plain words.
    pub async fn copy_events(&self, group_id: &str) -> Result<Vec<CopyEvent>> {
        self.field(Method::GET, &format!("/groups/{}/events", enc(group_id)), "events", Request::default()).await
    }
}

/// A path segment, escaped.
fn enc(segment: &str) -> String {
    segment.bytes().map(|b| if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) { (b as char).to_string() } else { format!("%{b:02X}") }).collect()
}

/// Everything you do to one trading account.
#[derive(Clone)]
pub struct AccountHandle {
    client: OrderFill,
    id: String,
    /// Trading calls may use the socket (set by `connect`, not by `client.account(id)`).
    pub(crate) socket: bool,
}

impl AccountHandle {
    pub fn id(&self) -> &str {
        &self.id
    }

    /// The socket form of a trading call: its method and params, key included.
    fn ws<'a>(&self, method: &'a str, request: &Request<'_>, mut params: Value) -> (&'a str, Value) {
        params["accountId"] = json!(self.id);
        params["idempotencyKey"] = json!(request.idempotency_key);
        (method, params)
    }

    fn path(&self, suffix: &str) -> String {
        format!("/accounts/{}{}", segment(&self.id), suffix)
    }

    pub async fn get(&self) -> Result<Account> {
        self.client.field(Method::GET, &self.path(""), "account", Request::default()).await
    }

    /// Change the stored password, name, chart symbol or connection mode. Only the
    /// fields you set are sent. A new password clears `login_failed`.
    pub async fn update(&self, changes: &AccountChanges) -> Result<Account> {
        let body = serde_json::to_value(changes).expect("AccountChanges serialises");
        self.client.field(Method::PATCH, &self.path(""), "account", Request { body: Some(body), ..Default::default() }).await
    }

    /// Remove the account and its stored credentials. Open positions stay open at the broker.
    pub async fn disconnect(&self) -> Result<()> {
        let _: Value = self.client.request(Method::DELETE, &self.path(""), Request::default()).await?;
        Ok(())
    }

    /// What this account's platform supports. Never connects the account.
    pub async fn capabilities(&self) -> Result<Capabilities> {
        self.client.field(Method::GET, &self.path("/capabilities"), "capabilities", Request::default()).await
    }

    /// Balance, positions and working orders in one round trip.
    pub async fn summary(&self) -> Result<AccountSummary> {
        self.client.request(Method::GET, &self.path("/summary"), Request::default()).await
    }

    /// Connected to the broker and allowed to trade right now, with the last round trip.
    pub async fn health(&self) -> Result<Health> {
        self.health_with(true).await
    }

    /// `health`; with `wake: false` it answers without logging the account in: an account
    /// with no open session reads `connected: false`, `state: "CLOSED"`.
    pub async fn health_with(&self, wake: bool) -> Result<Health> {
        let query = if wake { Vec::new() } else { vec![("wake", "false".to_string())] };
        self.client.field(Method::GET, &self.path("/health"), "health", Request { query, ..Default::default() }).await
    }

    /// Balance, equity and margin: `summary().account`.
    pub async fn info(&self) -> Result<AccountSnapshot> {
        Ok(self.summary().await?.account)
    }

    pub async fn positions(&self) -> Result<Vec<Position>> {
        self.client.field(Method::GET, &self.path("/positions"), "positions", Request::default()).await
    }

    pub async fn orders(&self) -> Result<Vec<Order>> {
        self.client.field(Method::GET, &self.path("/orders"), "orders", Request::default()).await
    }

    /// Fills, including closes. The last 24 hours with `Range::default()`.
    pub async fn executions(&self, range: &Range) -> Result<Vec<Execution>> {
        let query = range_query(range.from.as_deref(), range.to.as_deref());
        self.client.field(Method::GET, &self.path("/executions"), "executions", Request { query, ..Default::default() }).await
    }

    /// Finished orders (filled, cancelled, rejected, expired), newest last. The last 24 hours with `Range::default()`.
    pub async fn order_history(&self, range: &Range) -> Result<Vec<HistoricalOrder>> {
        let query = range_query(range.from.as_deref(), range.to.as_deref());
        self.client.field(Method::GET, &self.path("/orders/history"), "orders", Request { query, ..Default::default() }).await
    }

    /// The latest bid and ask. To follow a price, stream `Ticks` instead of polling this.
    pub async fn quote(&self, symbol: &str) -> Result<Quote> {
        self.client
            .field(Method::GET, &self.path(&format!("/quotes/{}", segment(symbol))), "quote", Request::default())
            .await
    }

    /// Price history: `CandlesQuery::latest(tf, n)` for the latest N, newest last, or
    /// `CandlesQuery::range(tf)` with `from`/`to`. At most 5,000 candles per call.
    pub async fn candles(&self, symbol: &str, query: &CandlesQuery) -> Result<Vec<Candle>> {
        let mut params = range_query(query.from.as_deref(), query.to.as_deref());
        params.push(("timeframe", query.timeframe.as_str().to_string()));
        if let Some(count) = query.count {
            params.push(("count", count.to_string()));
        }
        let query = params;
        let path = self.path(&format!("/candles/{}", segment(symbol)));
        self.client.field(Method::GET, &path, "candles", Request { query, ..Default::default() }).await
    }

    /// Digits, volume limits, and whether each symbol is tradable right now.
    pub async fn instruments(&self) -> Result<Vec<Instrument>> {
        self.client.field(Method::GET, &self.path("/instruments"), "instruments", Request::default()).await
    }

    /// Margin an order would tie up, in the account currency.
    pub async fn margin_for(&self, input: &MarginFor) -> Result<MarginEstimate> {
        let body = serde_json::to_value(input).expect("MarginFor serialises");
        self.client.request(Method::POST, &self.path("/margin"), Request { body: Some(body), ..Default::default() }).await
    }

    /// Profit or loss between two prices, in the account currency. Sizes a stop from a risk amount.
    pub async fn profit_for(&self, input: &ProfitFor) -> Result<ProfitEstimate> {
        let body = serde_json::to_value(input).expect("ProfitFor serialises");
        self.client.request(Method::POST, &self.path("/profit"), Request { body: Some(body), ..Default::default() }).await
    }

    /// What this account can trade, with both spellings.
    pub async fn symbols(&self, options: &SymbolsQuery) -> Result<SymbolList> {
        let mut query = Vec::new();
        if let Some(q) = &options.q {
            query.push(("q", q.clone()));
        }
        if options.all {
            query.push(("all", "true".to_string()));
        }
        self.client.request(Method::GET, &self.path("/symbols"), Request { query, ..Default::default() }).await
    }

    /// What one name resolves to here. `place_order` resolves too; this is for looking.
    pub async fn resolve_symbol(&self, symbol: &str) -> Result<ResolvedSymbol> {
        self.client
            .field(Method::GET, &self.path(&format!("/symbols/{}", segment(symbol))), "symbol", Request::default())
            .await
    }

    /// Pin a canonical name to a broker symbol, or pass None to hand it back. Yours always wins.
    pub async fn set_symbol_override(&self, canonical: &str, broker_symbol: Option<&str>) -> Result<Option<ResolvedSymbol>> {
        let path = self.path(&format!("/symbols/{}", segment(canonical)));
        let body = json!({ "brokerSymbol": broker_symbol });
        self.client.field(Method::PUT, &path, "symbol", Request { body: Some(body), ..Default::default() }).await
    }

    // ── TradingView alerts ─────────────────────────────────────────────────

    /// The account's TradingView webhook: its URL, settings and messages ready to paste.
    pub async fn webhook(&self) -> Result<Webhook> {
        self.client.field(Method::GET, &self.path("/webhook"), "webhook", Request::default()).await
    }

    /// Turn the webhook on, or replace its URL. The old URL stops working at once.
    pub async fn rotate_webhook(&self) -> Result<Webhook> {
        self.client.field(Method::POST, &self.path("/webhook/rotate"), "webhook", Request::default()).await
    }

    /// Change some of the webhook's settings; the rest stay as they are.
    pub async fn set_webhook_settings(&self, changes: &WebhookSettingsChanges) -> Result<Webhook> {
        let body = serde_json::to_value(changes).expect("WebhookSettingsChanges serialises");
        self.client.field(Method::PATCH, &self.path("/webhook"), "webhook", Request { body: Some(body), ..Default::default() }).await
    }

    /// Turn the webhook off. Alerts sent to its URL stop trading at once.
    pub async fn disable_webhook(&self) -> Result<()> {
        let _: Value = self.client.request(Method::DELETE, &self.path("/webhook"), Request::default()).await?;
        Ok(())
    }

    /// The last 200 alerts this account received, newest first, with what each did.
    pub async fn webhook_deliveries(&self) -> Result<Vec<WebhookDelivery>> {
        self.client.field(Method::GET, &self.path("/webhook/deliveries"), "deliveries", Request::default()).await
    }

    /// Replace the account's symbol map: canonical name → spellings to try, in order.
    /// A pin from `set_symbol_override` still wins. An empty map clears it.
    pub async fn set_symbol_map(&self, map: &SymbolMap) -> Result<SymbolList> {
        let body = json!({ "symbolMap": map });
        self.client.request(Method::PUT, &self.path("/symbols"), Request { body: Some(body), ..Default::default() }).await
    }

    // ── trading ──────────────────────────────────────────────────────────────
    //
    // Every call below that changes the account sends an idempotency key, made
    // here when you do not set one. That is what makes a retry after a dropped
    // connection safe: the same key returns the first result instead of acting
    // twice. If you retry across process restarts, pass your own stable key as
    // `Some("…")`; `None` makes one.

    /// Place an order. `ok == false` on the result is the broker declining, with its
    /// reason in `message`: an answer, not an `Err`.
    pub async fn place_order(&self, order: &PlaceOrder, idempotency_key: Option<&str>) -> Result<OrderResult> {
        let body = serde_json::to_value(order).expect("PlaceOrder serialises");
        let request = Request { body: Some(body), idempotency_key: Some(key_or_new(idempotency_key)), ..Default::default() };
        let ws = self.ws("orders.place", &request, body_of(&request));
        self.client.trade(self.socket, ws, Method::POST, &self.path("/orders"), request).await
    }

    /// What the broker would say to this order, margin included, without sending it.
    pub async fn check_order(&self, order: &PlaceOrder) -> Result<OrderCheck> {
        let body = serde_json::to_value(order).expect("PlaceOrder serialises");
        self.client.field(Method::POST, &self.path("/orders/check"), "check", Request { body: Some(body), ..Default::default() }).await
    }

    pub async fn cancel_order(&self, ticket: &str, idempotency_key: Option<&str>) -> Result<OrderResult> {
        let request = Request { idempotency_key: Some(key_or_new(idempotency_key)), ..Default::default() };
        let ws = self.ws("orders.cancel", &request, json!({ "ticket": ticket }));
        self.client.trade(self.socket, ws, Method::DELETE, &self.path(&format!("/orders/{}", segment(ticket))), request).await
    }

    /// Move a pending order's price or stops. Anything left as None is kept.
    pub async fn modify_order(&self, ticket: &str, changes: &ModifyOrder, idempotency_key: Option<&str>) -> Result<OrderResult> {
        let body = present(json!({
            "price": changes.price,
            "stopLoss": changes.stop_loss,
            "stopLossPips": changes.stop_loss_pips,
            "stopLossPercent": changes.stop_loss_percent,
            "takeProfit": changes.take_profit,
            "takeProfitPips": changes.take_profit_pips,
            "takeProfitPercent": changes.take_profit_percent,
        }));
        let request = Request { body: Some(body), idempotency_key: Some(key_or_new(idempotency_key)), ..Default::default() };
        let ws = self.ws("orders.modify", &request, with_ticket(ticket, body_of(&request)));
        self.client.trade(self.socket, ws, Method::PATCH, &self.path(&format!("/orders/{}", segment(ticket))), request).await
    }

    pub async fn modify_position(&self, ticket: &str, changes: &ModifyPosition, idempotency_key: Option<&str>) -> Result<OrderResult> {
        let body = present(json!({
            "stopLoss": changes.stop_loss,
            "stopLossPips": changes.stop_loss_pips,
            "stopLossPercent": changes.stop_loss_percent,
            "takeProfit": changes.take_profit,
            "takeProfitPips": changes.take_profit_pips,
            "takeProfitPercent": changes.take_profit_percent,
        }));
        let request = Request { body: Some(body), idempotency_key: Some(key_or_new(idempotency_key)), ..Default::default() };
        let ws = self.ws("positions.modify", &request, with_ticket(ticket, body_of(&request)));
        self.client.trade(self.socket, ws, Method::PATCH, &self.path(&format!("/positions/{}", segment(ticket))), request).await
    }

    /// Close at market: all of it, some lots, or a percent. See `ClosePosition`.
    pub async fn close_position(&self, ticket: &str, how: &ClosePosition, idempotency_key: Option<&str>) -> Result<OrderResult> {
        let mut query = Vec::new();
        if let Some(v) = how.volume {
            query.push(("volume", v.to_string()));
        }
        if let Some(p) = how.percent {
            query.push(("percent", p.to_string()));
        }
        let request = Request { query, idempotency_key: Some(key_or_new(idempotency_key)), ..Default::default() };
        let ws = self.ws("positions.close", &request, present(json!({ "ticket": ticket, "volume": how.volume, "percent": how.percent })));
        self.client.trade(self.socket, ws, Method::DELETE, &self.path(&format!("/positions/{}", segment(ticket))), request).await
    }

    /// Close everything, or one symbol, or only the winners or losers. Closes the
    /// broker accepted but had not confirmed come back in `pending`: not failures.
    pub async fn close_positions(&self, options: &ClosePositions, idempotency_key: Option<&str>) -> Result<CloseSummary> {
        let mut query = Vec::new();
        if let Some(symbol) = &options.symbol {
            query.push(("symbol", symbol.clone()));
        }
        if let Some(filter) = options.filter {
            query.push(("filter", filter.as_str().to_string()));
        }
        if let Some(percent) = options.percent {
            query.push(("percent", percent.to_string()));
        }
        let request = Request { query, idempotency_key: Some(key_or_new(idempotency_key)), ..Default::default() };
        let filter = options.filter.map(|f| f.as_str());
        let ws = self.ws("positions.closeAll", &request, present(json!({ "symbol": options.symbol, "filter": filter, "percent": options.percent })));
        self.client.trade(self.socket, ws, Method::DELETE, &self.path("/positions"), request).await
    }

    /// `close_positions` with no filter: everything, or everything on `symbol`.
    pub async fn close_all(&self, symbol: Option<&str>, idempotency_key: Option<&str>) -> Result<CloseSummary> {
        self.close_filtered(symbol, CloseFilter::All, idempotency_key).await
    }

    /// Close only the positions in profit.
    pub async fn close_profitable(&self, symbol: Option<&str>, idempotency_key: Option<&str>) -> Result<CloseSummary> {
        self.close_filtered(symbol, CloseFilter::Profitable, idempotency_key).await
    }

    /// Close only the positions at a loss.
    pub async fn close_losing(&self, symbol: Option<&str>, idempotency_key: Option<&str>) -> Result<CloseSummary> {
        self.close_filtered(symbol, CloseFilter::Losing, idempotency_key).await
    }

    async fn close_filtered(&self, symbol: Option<&str>, filter: CloseFilter, idempotency_key: Option<&str>) -> Result<CloseSummary> {
        let mut options = ClosePositions::new().filter(filter);
        if let Some(symbol) = symbol {
            options = options.symbol(symbol);
        }
        self.close_positions(&options, idempotency_key).await
    }
}

fn range_query<'a>(from: Option<&str>, to: Option<&str>) -> Vec<(&'a str, String)> {
    let mut query = Vec::new();
    if let Some(from) = from {
        query.push(("from", from.to_string()));
    }
    if let Some(to) = to {
        query.push(("to", to.to_string()));
    }
    query
}

/// Stop changes for an open position. Each stop is one way only: price, pips or percent.
/// `ModifyPosition::new().stop_loss_pips(15.0)`.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct ModifyPosition {
    pub stop_loss: Option<f64>,
    pub stop_loss_pips: Option<f64>,
    pub stop_loss_percent: Option<f64>,
    pub take_profit: Option<f64>,
    pub take_profit_pips: Option<f64>,
    pub take_profit_percent: Option<f64>,
}

/// A pending order's new price and stops. Anything left as None is kept.
/// `ModifyOrder::new().price(1.074).stop_loss_pips(20.0)`.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct ModifyOrder {
    pub price: Option<f64>,
    pub stop_loss: Option<f64>,
    pub stop_loss_pips: Option<f64>,
    pub stop_loss_percent: Option<f64>,
    pub take_profit: Option<f64>,
    pub take_profit_pips: Option<f64>,
    pub take_profit_percent: Option<f64>,
}

macro_rules! stop_setters {
    () => {
        pub fn new() -> Self {
            Self::default()
        }
        pub fn stop_loss(mut self, price: f64) -> Self {
            self.stop_loss = Some(price);
            self
        }
        pub fn stop_loss_pips(mut self, pips: f64) -> Self {
            self.stop_loss_pips = Some(pips);
            self
        }
        pub fn stop_loss_percent(mut self, percent: f64) -> Self {
            self.stop_loss_percent = Some(percent);
            self
        }
        pub fn take_profit(mut self, price: f64) -> Self {
            self.take_profit = Some(price);
            self
        }
        pub fn take_profit_pips(mut self, pips: f64) -> Self {
            self.take_profit_pips = Some(pips);
            self
        }
        pub fn take_profit_percent(mut self, percent: f64) -> Self {
            self.take_profit_percent = Some(percent);
            self
        }
    };
}

impl ModifyPosition {
    stop_setters!();
}

impl ModifyOrder {
    stop_setters!();
    pub fn price(mut self, price: f64) -> Self {
        self.price = Some(price);
        self
    }
}

/// How much of one position `close_position` closes: all of it, some lots, or a percent
/// (above 0, at most 100, rounded down to the lot step). Lots or percent, not both.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct ClosePosition {
    pub volume: Option<f64>,
    pub percent: Option<f64>,
}

impl ClosePosition {
    /// The whole position.
    pub fn all() -> Self {
        Self::default()
    }
    pub fn lots(volume: f64) -> Self {
        Self { volume: Some(volume), ..Self::default() }
    }
    pub fn percent(percent: f64) -> Self {
        Self { percent: Some(percent), ..Self::default() }
    }
}

/// Which positions `close_positions` closes. The default closes everything.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct ClosePositions {
    pub symbol: Option<String>,
    pub filter: Option<CloseFilter>,
    pub percent: Option<f64>,
}

impl ClosePositions {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn symbol(mut self, symbol: impl Into<String>) -> Self {
        self.symbol = Some(symbol.into());
        self
    }
    pub fn filter(mut self, filter: CloseFilter) -> Self {
        self.filter = Some(filter);
        self
    }
    /// Close this share of every matching position (above 0, at most 100).
    pub fn percent(mut self, percent: f64) -> Self {
        self.percent = Some(percent);
        self
    }
}

pub struct Brokers<'a> {
    client: &'a OrderFill,
}

impl Brokers<'_> {
    /// Search by brand name. Popular, tested brokers come first.
    pub async fn list(&self, query: Option<&str>) -> Result<Vec<Broker>> {
        let query = query.map(|q| vec![("q", q.to_string())]).unwrap_or_default();
        self.client.field(Method::GET, "/brokers", "brokers", Request { query, ..Default::default() }).await
    }

    pub async fn servers(&self, slug: &str) -> Result<Vec<BrokerServer>> {
        self.client.field(Method::GET, &format!("/brokers/{}/servers", segment(slug)), "servers", Request::default()).await
    }

    /// Which broker a server name belongs to. `broker` is None for one we have not catalogued.
    pub async fn resolve(&self, server: &str) -> Result<BrokerMatch> {
        let body = json!({ "server": server });
        self.client.request(Method::POST, "/brokers/resolve", Request { body: Some(body), ..Default::default() }).await
    }
}

pub struct TeamApi<'a> {
    client: &'a OrderFill,
}

impl TeamApi<'_> {
    /// The team, its members, and its plan's limits.
    pub async fn get(&self) -> Result<Team> {
        self.client.request(Method::GET, "/team", Request::default()).await
    }

    pub async fn mine(&self) -> Result<Vec<TeamMembership>> {
        self.client.field(Method::GET, "/team/mine", "teams", Request::default()).await
    }

    /// `role` defaults to `member`.
    pub async fn invite(&self, email: &str, role: Option<&str>) -> Result<Value> {
        let body = json!({ "email": email, "role": role.unwrap_or("member") });
        self.client.field(Method::POST, "/team/invites", "invite", Request { body: Some(body), ..Default::default() }).await
    }

    pub async fn revoke_invite(&self, invite_id: &str) -> Result<()> {
        let _: Value = self.client.request(Method::DELETE, &format!("/team/invites/{}", segment(invite_id)), Request::default()).await?;
        Ok(())
    }

    pub async fn accept(&self, token: &str) -> Result<Value> {
        let body = json!({ "token": token });
        self.client.field(Method::POST, "/team/accept", "team", Request { body: Some(body), ..Default::default() }).await
    }

    pub async fn set_role(&self, user_id: &str, role: &str) -> Result<()> {
        let body = json!({ "role": role });
        let _: Value = self
            .client
            .request(Method::PUT, &format!("/team/members/{}", segment(user_id)), Request { body: Some(body), ..Default::default() })
            .await?;
        Ok(())
    }

    pub async fn remove(&self, user_id: &str) -> Result<()> {
        let _: Value = self.client.request(Method::DELETE, &format!("/team/members/{}", segment(user_id)), Request::default()).await?;
        Ok(())
    }

    pub async fn invoices(&self) -> Result<Vec<Invoice>> {
        self.client.field(Method::GET, "/team/billing", "invoices", Request::default()).await
    }
}

pub struct Keys<'a> {
    client: &'a OrderFill,
}

impl Keys<'_> {
    /// The returned `key` is shown exactly once. Store it before doing anything else.
    pub async fn create(&self, name: &str, scope: KeyScope) -> Result<MintedKey> {
        let body = json!({ "name": name, "scope": scope.as_str() });
        self.client.field(Method::POST, "/keys", "key", Request { body: Some(body), ..Default::default() }).await
    }

    pub async fn list(&self) -> Result<Vec<ApiKey>> {
        self.client.field(Method::GET, "/keys", "keys", Request::default()).await
    }

    pub async fn revoke(&self, key_id: &str) -> Result<()> {
        let _: Value = self.client.request(Method::DELETE, &format!("/keys/{}", segment(key_id)), Request::default()).await?;
        Ok(())
    }
}
