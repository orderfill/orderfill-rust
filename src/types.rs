//! Wire types for the OrderFill API.
//!
//! snake_case here, camelCase on the wire; serde does the mapping. Unknown fields
//! from the server are ignored, so a newer API never breaks an older client.

use serde::{Deserialize, Serialize};

macro_rules! wire_enum {
    ($(#[$meta:meta])* $name:ident { $($variant:ident => $wire:literal),+ $(,)? }) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
        pub enum $name { $(#[serde(rename = $wire)] $variant),+ }

        impl $name {
            pub fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $wire),+ }
            }
        }
    };
}

wire_enum!(Platform { Mt5 => "mt5", Mt4 => "mt4" });
wire_enum!(Transport { Auto => "auto", Ea => "ea", Api => "api" });
wire_enum!(Side { Buy => "buy", Sell => "sell" });
wire_enum!(OrderKind { Market => "market", Limit => "limit", Stop => "stop" });
wire_enum!(KeyScope { Read => "read", Trade => "trade" });
wire_enum!(MarginMode { Hedging => "hedging", Netting => "netting" });
wire_enum!(Entry { In => "in", Out => "out", InOut => "inout" });
wire_enum!(CloseFilter { All => "all", Profitable => "profitable", Losing => "losing" });
wire_enum!(Timeframe { M1 => "M1", M5 => "M5", M15 => "M15", M30 => "M30", H1 => "H1", H4 => "H4", D1 => "D1", W1 => "W1" });
wire_enum!(
    /// The streams `OrderFillStream::watch` can follow. `Ticks` needs a symbol.
    StreamName { Positions => "positions", Orders => "orders", Executions => "executions", Account => "account", Ticks => "ticks" }
);

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Broker {
    pub slug: String,
    pub name: String,
    pub popular: bool,
    /// Whether an account on this broker will connect today. When false you can
    /// still add the account; it starts working once the broker is set up.
    pub connectable: bool,
    pub logo_url: Option<String>,
    pub default_symbol: Option<String>,
    pub server_prefixes: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BrokerServer {
    pub name: String,
    pub kind: String,
    pub verified: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BrokerMatch {
    /// None when we have not catalogued the broker: not a refusal.
    pub broker: Option<Broker>,
    pub servers: Vec<BrokerServer>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Account {
    pub id: String,
    pub platform: Platform,
    pub login: String,
    pub server: String,
    pub transport: Transport,
    pub label: Option<String>,
    pub status: String,
    pub chart_symbol: Option<String>,
}

/// What [`AccountHandle::update`](crate::AccountHandle::update) may change. Unset fields are not sent.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountChanges {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub password: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub chart_symbol: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transport: Option<Transport>,
}

/// What `connect` and `add_account` need. Build it with [`Connect::new`] and the setters.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Connect {
    /// Defaults to MT5 on the server.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub platform: Option<Platform>,
    pub login: String,
    pub password: String,
    /// Exactly as MetaTrader spells it, e.g. `Exness-MT5Trial9`.
    pub server: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transport: Option<Transport>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub broker_slug: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub broker_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub chart_symbol: Option<String>,
    /// This broker's spellings for canonical names, tried in order; the first the
    /// account has is used. Aliases only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub symbol_map: Option<SymbolMap>,
    /// `client.connect` returns without waiting for the account to log in. Not sent.
    #[serde(skip)]
    pub no_wait: bool,
    /// How long `client.connect` waits (default 120 s). Not sent.
    #[serde(skip)]
    pub timeout: Option<std::time::Duration>,
    /// How often `client.connect` asks `health()` while waiting (default 2 s). Not sent.
    #[serde(skip)]
    pub poll_interval: Option<std::time::Duration>,
}

/// Canonical name → this broker's spellings, tried in order. At most 5 per name.
pub type SymbolMap = std::collections::BTreeMap<String, Vec<String>>;

impl Connect {
    /// Only these three are needed; everything else has a default.
    pub fn new(login: impl Into<String>, password: impl Into<String>, server: impl Into<String>) -> Self {
        Self {
            platform: None,
            login: login.into(),
            password: password.into(),
            server: server.into(),
            transport: None,
            label: None,
            broker_slug: None,
            broker_name: None,
            chart_symbol: None,
            symbol_map: None,
            no_wait: false,
            timeout: None,
            poll_interval: None,
        }
    }
    pub fn platform(mut self, platform: Platform) -> Self {
        self.platform = Some(platform);
        self
    }
    pub fn chart_symbol(mut self, symbol: impl Into<String>) -> Self {
        self.chart_symbol = Some(symbol.into());
        self
    }
    /// `false` returns as soon as the account is added, without waiting for it to log in.
    pub fn wait(mut self, wait: bool) -> Self {
        self.no_wait = !wait;
        self
    }
    /// Bound the wait; past it `connect` fails with `ErrorCode::Timeout`. Default 120 s.
    pub fn timeout(mut self, timeout: std::time::Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }
    pub fn poll_interval(mut self, interval: std::time::Duration) -> Self {
        self.poll_interval = Some(interval);
        self
    }
    pub fn transport(mut self, transport: Transport) -> Self {
        self.transport = Some(transport);
        self
    }
    pub fn label(mut self, label: impl Into<String>) -> Self {
        self.label = Some(label.into());
        self
    }
    pub fn broker_name(mut self, name: impl Into<String>) -> Self {
        self.broker_name = Some(name.into());
        self
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
/// What `add_account` returns.
pub struct ConnectResult {
    pub account: Account,
    /// Some when the account was saved but cannot connect yet. Show it.
    pub notice: Option<String>,
    /// False when this login was already added: the same account again (spec §3.2).
    #[serde(default)]
    pub created: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountSnapshot {
    pub login: String,
    pub currency: String,
    pub balance: f64,
    pub equity: f64,
    pub margin: f64,
    pub margin_free: f64,
    pub profit: f64,
    /// 100 means 1:100.
    pub leverage: f64,
    pub credit: f64,
    /// Equity over margin, in percent. None with no margin in use.
    pub margin_level: Option<f64>,
    /// Under netting an opposite order shrinks the position instead of opening a second.
    pub margin_mode: MarginMode,
}

// Every object that names an instrument carries both names: `symbol` is the
// canonical one where one exists (else the broker's), `broker_symbol` is exactly
// what the broker calls it. Either is valid to send back.

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Position {
    pub ticket: String,
    pub symbol: String,
    pub broker_symbol: String,
    pub side: Side,
    pub volume: f64,
    pub open_price: f64,
    pub current_price: f64,
    pub stop_loss: Option<f64>,
    pub take_profit: Option<f64>,
    pub profit: f64,
    /// Overnight financing charged so far.
    pub swap: f64,
    pub opened_at: i64,
    /// The stops it was opened with through OrderFill (`stop_loss`/`take_profit` are the
    /// current ones, which may have moved). None when opened elsewhere.
    #[serde(default)]
    pub initial_stop_loss: Option<f64>,
    #[serde(default)]
    pub initial_take_profit: Option<f64>,
    /// The MetaTrader magic number (0 when none).
    #[serde(default)]
    pub magic: i64,
    #[serde(default)]
    pub comment: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Order {
    pub ticket: String,
    pub symbol: String,
    pub broker_symbol: String,
    pub side: Side,
    pub kind: OrderKind,
    pub volume: f64,
    pub price: Option<f64>,
    pub stop_loss: Option<f64>,
    pub take_profit: Option<f64>,
    pub placed_at: i64,
    /// The MetaTrader magic number (0 when none).
    #[serde(default)]
    pub magic: i64,
    #[serde(default)]
    pub comment: String,
}

/// A finished order: filled, cancelled, rejected or expired (spec §3.4).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HistoricalOrder {
    pub ticket: String,
    /// The position a filled order opened or closed.
    #[serde(default)]
    pub position_ticket: Option<String>,
    pub symbol: String,
    pub broker_symbol: String,
    pub side: Side,
    pub kind: OrderKind,
    pub volume: f64,
    pub price: Option<f64>,
    pub stop_loss: Option<f64>,
    pub take_profit: Option<f64>,
    /// "filled", "partial", "cancelled", "rejected", "expired" or "other".
    pub state: String,
    pub placed_at: i64,
    #[serde(default)]
    pub done_at: Option<i64>,
    /// The MetaTrader magic number (0 when none).
    #[serde(default)]
    pub magic: i64,
    #[serde(default)]
    pub comment: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Execution {
    pub id: String,
    /// The position this fill belongs to.
    pub ticket: String,
    pub symbol: String,
    pub broker_symbol: String,
    pub side: Side,
    pub volume: f64,
    pub price: f64,
    pub profit: f64,
    pub commission: f64,
    pub swap: f64,
    pub fee: f64,
    /// Opened a position, closed one, or reversed it.
    pub entry: Entry,
    /// The order that produced this fill.
    pub order_ticket: String,
    /// Why it happened: "client", "manual", "expert", "sl", "tp", "stopout" or "other".
    #[serde(default)]
    pub reason: Option<String>,
    pub at: i64,
    /// The MetaTrader magic number (0 when none).
    #[serde(default)]
    pub magic: i64,
    #[serde(default)]
    pub comment: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccountSummary {
    pub account: AccountSnapshot,
    pub positions: Vec<Position>,
    pub orders: Vec<Order>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Quote {
    pub symbol: String,
    pub broker_symbol: String,
    pub bid: f64,
    pub ask: f64,
    pub time: i64,
    /// MT4 times are whole seconds: such a quote looks up to a second older than it is.
    #[serde(default)]
    pub approximate_time: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Candle {
    pub time: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Instrument {
    pub symbol: String,
    pub broker_symbol: String,
    pub description: String,
    pub digits: u32,
    pub min_volume: f64,
    pub max_volume: f64,
    pub volume_step: f64,
    /// Units in one lot.
    pub contract_size: f64,
    /// The smallest price move, and what it is worth for one lot in the account currency.
    pub tick_size: f64,
    pub tick_value: f64,
    /// Overnight financing per lot, as the broker quotes it.
    pub swap_long: f64,
    pub swap_short: f64,
    pub base_currency: String,
    pub profit_currency: String,
    pub margin_currency: String,
    pub tradable: bool,
    /// How close to the price, in points, a stop may be set. 0 is no limit; None, the terminal does not say.
    #[serde(default)]
    pub stops_level: Option<f64>,
    /// How close the price may come to an order or stop before it can no longer be changed.
    #[serde(default)]
    pub freeze_level: Option<f64>,
}

/// Whether the account can trade right now.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Health {
    pub connected: bool,
    pub trade_allowed: bool,
    /// Last measured round trip to the broker. None before the first one.
    pub ping_ms: Option<f64>,
    pub build: u32,
    /// The account's engine session: READY, or DEGRADED while it reconnects to the broker.
    #[serde(default)]
    pub state: Option<String>,
    /// While a connect is under way (`health` with `wake: false` on an account not connected yet).
    #[serde(default)]
    pub connecting: Option<Connecting>,
}

/// What a connect under way is doing. Stages, in order: `preparing`, `finding_server`, `logging_in`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Connecting {
    pub stage: String,
    /// Unix milliseconds when this stage began.
    pub started_at: i64,
    /// Which try this is, from 1.
    pub attempt: u32,
    /// True when the broker is slower to answer than usual.
    #[serde(default)]
    pub slow: Option<bool>,
}

/// Margin an order would need. `MarginFor::new("XAUUSD", Side::Buy, 0.1)` prices at the market.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarginFor {
    pub symbol: String,
    pub side: Side,
    pub volume: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub price: Option<f64>,
}

impl MarginFor {
    pub fn new(symbol: impl Into<String>, side: Side, volume: f64) -> Self {
        Self { symbol: symbol.into(), side, volume, price: None }
    }
    pub fn price(mut self, price: f64) -> Self {
        self.price = Some(price);
        self
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarginEstimate {
    /// In the account currency.
    pub margin: f64,
    /// The price it was worked out at.
    pub price: f64,
}

/// Profit or loss between two prices.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProfitFor {
    pub symbol: String,
    pub side: Side,
    pub volume: f64,
    pub open: f64,
    pub close: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProfitEstimate {
    /// In the account currency; negative is a loss.
    pub profit: f64,
}

/// `CandlesQuery::latest(Timeframe::M1, 100)` or `CandlesQuery::range(Timeframe::H1).from("2026-09-01")`.
#[derive(Debug, Clone)]
pub struct CandlesQuery {
    pub timeframe: Timeframe,
    pub from: Option<String>,
    pub to: Option<String>,
    pub count: Option<u32>,
}

impl CandlesQuery {
    /// The latest `count`, newest last.
    pub fn latest(timeframe: Timeframe, count: u32) -> Self {
        Self { timeframe, from: None, to: None, count: Some(count) }
    }
    /// A range; the last 24 hours until `from`/`to` say otherwise.
    pub fn range(timeframe: Timeframe) -> Self {
        Self { timeframe, from: None, to: None, count: None }
    }
    /// Unix milliseconds or ISO 8601.
    pub fn from(mut self, from: impl Into<String>) -> Self {
        self.from = Some(from.into());
        self
    }
    pub fn to(mut self, to: impl Into<String>) -> Self {
        self.to = Some(to.into());
        self
    }
}

/// A time range, Unix milliseconds or ISO 8601. The default is the last 24 hours.
#[derive(Debug, Clone, Default)]
pub struct Range {
    pub from: Option<String>,
    pub to: Option<String>,
}

/// `all` adds instruments no canonical name covers; `q` filters by either name.
#[derive(Debug, Clone, Default)]
pub struct SymbolsQuery {
    pub q: Option<String>,
    pub all: bool,
}

/// An order. `PlaceOrder::market("XAUUSD", Side::Buy, 0.1).stop_loss(2300.0)`.
///
/// Each stop is given one way only: a price (`stop_loss`), a distance in pips
/// (`stop_loss_pips`) or a percent of the entry price (`stop_loss_percent`). The same for take profit.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct PlaceOrder {
    /// Canonical (`XAUUSD`) or the broker's exact name. Never write a suffix yourself.
    pub symbol: String,
    pub side: Side,
    pub volume: f64,
    #[serde(default = "market")]
    pub kind: OrderKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub price: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stop_loss: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub take_profit: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub stop_loss_pips: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub stop_loss_percent: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub take_profit_pips: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub take_profit_percent: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    /// MetaTrader magic number. OrderFill stamps 20250101 when you give none.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub magic: Option<i64>,
}

fn market() -> OrderKind {
    OrderKind::Market
}

impl PlaceOrder {
    pub fn market(symbol: impl Into<String>, side: Side, volume: f64) -> Self {
        Self {
            symbol: symbol.into(),
            side,
            volume,
            kind: OrderKind::Market,
            price: None,
            stop_loss: None,
            take_profit: None,
            stop_loss_pips: None,
            stop_loss_percent: None,
            take_profit_pips: None,
            take_profit_percent: None,
            comment: None,
            magic: None,
        }
    }
    pub fn limit(symbol: impl Into<String>, side: Side, volume: f64, price: f64) -> Self {
        Self { kind: OrderKind::Limit, price: Some(price), ..Self::market(symbol, side, volume) }
    }
    pub fn stop(symbol: impl Into<String>, side: Side, volume: f64, price: f64) -> Self {
        Self { kind: OrderKind::Stop, price: Some(price), ..Self::market(symbol, side, volume) }
    }
    pub fn stop_loss(mut self, price: f64) -> Self {
        self.stop_loss = Some(price);
        self
    }
    pub fn take_profit(mut self, price: f64) -> Self {
        self.take_profit = Some(price);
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
    pub fn take_profit_pips(mut self, pips: f64) -> Self {
        self.take_profit_pips = Some(pips);
        self
    }
    pub fn take_profit_percent(mut self, percent: f64) -> Self {
        self.take_profit_percent = Some(percent);
        self
    }
    pub fn comment(mut self, comment: impl Into<String>) -> Self {
        self.comment = Some(comment.into());
        self
    }
    pub fn magic(mut self, magic: i64) -> Self {
        self.magic = Some(magic);
        self
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[non_exhaustive]
pub struct OrderResult {
    /// False is the broker declining (market closed, no margin), not an error.
    pub ok: bool,
    pub ticket: Option<String>,
    pub price: Option<f64>,
    pub message: String,
    /// MT4 only: after a partial close, the ticket the rest of the position now has.
    #[serde(rename = "remainingTicket", default, skip_serializing_if = "Option::is_none")]
    pub remaining_ticket: Option<String>,
    /// Where the time went, when the server says (older servers do not).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timings: Option<OrderTimings>,
    /// The stop loss price that was set. Absent on older servers.
    #[serde(rename = "stopLoss", default, skip_serializing_if = "Option::is_none")]
    pub stop_loss: Option<f64>,
    /// The take profit price that was set. Absent on older servers.
    #[serde(rename = "takeProfit", default, skip_serializing_if = "Option::is_none")]
    pub take_profit: Option<f64>,
    /// The lots a close actually closed. Absent on older servers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volume: Option<f64>,
}

/// Milliseconds: the whole call on OrderFill's side, its own share, the engine, and the broker.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OrderTimings {
    pub total_ms: f64,
    pub platform_ms: f64,
    pub engine_ms: f64,
    pub broker_ms: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OrderCheck {
    pub ok: bool,
    pub margin: Option<f64>,
    pub margin_free: Option<f64>,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CloseFailure {
    pub ticket: String,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[non_exhaustive]
pub struct CloseSummary {
    pub ok: bool,
    pub requested: u32,
    pub closed: u32,
    /// Accepted by the broker, not yet confirmed. Not failures.
    pub pending: Vec<String>,
    pub failures: Vec<CloseFailure>,
    pub message: String,
    /// Where the time went, as on an `OrderResult`. Absent on older servers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timings: Option<OrderTimings>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Capabilities {
    pub quotes: bool,
    pub candles: bool,
    pub ticks: bool,
    pub executions: bool,
    pub pending_orders: bool,
    pub order_check: bool,
    pub close_filters: bool,
    pub raw_symbols: bool,
    pub modify_order: bool,
    pub health: bool,
    /// `margin_for` and `profit_for`.
    pub calc: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedSymbol {
    /// None for an instrument no canonical name covers; trade it by `broker_symbol`.
    pub canonical: Option<String>,
    pub broker_symbol: String,
    pub tradable: bool,
    /// override, exact, affix, prefix, currency or raw.
    pub how: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Unresolved {
    pub canonical: String,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SymbolList {
    /// The suffix this account's broker uses. Empty for none.
    pub affix: String,
    pub symbols: Vec<ResolvedSymbol>,
    /// Names we refused to map, and why. Deliberately not guessed at.
    pub unresolved: Vec<Unresolved>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlanLimits {
    pub code: String,
    pub name: String,
    pub account_cap: u32,
    pub session_cap: u32,
    /// Reads per second for the whole team. None is uncapped.
    pub reads_per_second: Option<u32>,
    /// Reads you may spend at once after a quiet spell.
    pub read_burst: u32,
    /// Trading calls per second, a budget separate from reads.
    pub orders_per_second: u32,
    /// The shortest stream interval the plan allows, in milliseconds.
    pub stream_interval_floor_ms: u32,
    pub idle_seconds: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TeamInfo {
    pub id: String,
    pub name: String,
    pub personal: bool,
    pub plan: String,
    pub your_role: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TeamMember {
    pub user_id: String,
    pub username: String,
    pub email: String,
    pub role: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Team {
    pub team: TeamInfo,
    pub limits: PlanLimits,
    pub members: Vec<TeamMember>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TeamMembership {
    pub id: String,
    pub name: String,
    pub personal: bool,
    pub plan: String,
    pub role: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Invoice {
    pub id: String,
    pub period: String,
    pub plan_code: String,
    pub status: String,
    pub subtotal_cents: i64,
    pub paid_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApiKey {
    pub id: String,
    pub name: String,
    pub prefix: String,
    pub scope: KeyScope,
    pub last_used_at: Option<String>,
    pub revoked_at: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MintedKey {
    pub id: String,
    pub name: String,
    pub prefix: String,
    pub scope: KeyScope,
    /// The whole key. Shown once. Store it now.
    pub key: String,
}

// ── TradingView alerts ───────────────────────────────────────────────────────

/// How an account's webhook trades. Every field has a default that works.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WebhookSettings {
    /// Lots when an alert gives none, and for TradingView's strategy message. None: the symbol's smallest.
    pub default_volume: Option<f64>,
    /// An alert asking for more lots than this trades nothing. None: no limit.
    pub max_volume: Option<f64>,
    /// A buy closes this symbol's sells first, and a sell its buys. On by default.
    pub close_opposite: bool,
    /// TradingView names → the name to trade, for chart feeds with their own names.
    #[serde(default)]
    pub symbols: std::collections::BTreeMap<String, String>,
}

/// What [`AccountHandle::set_webhook_settings`](crate::AccountHandle::set_webhook_settings) changes.
/// Unset fields are not sent; `Some(None)` clears a lot size.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WebhookSettingsChanges {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_volume: Option<Option<f64>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_volume: Option<Option<f64>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub close_opposite: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub symbols: Option<std::collections::BTreeMap<String, String>>,
}

/// Ready to paste into an alert placed by hand. A strategy alert needs none.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WebhookMessages {
    pub buy: String,
    pub sell: String,
    pub close_all: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Webhook {
    pub enabled: bool,
    /// Paste into the alert's Webhook URL box. A secret: anyone with it can trade the account.
    pub url: Option<String>,
    pub settings: WebhookSettings,
    pub messages: Option<WebhookMessages>,
    /// The same order as JSON.
    pub example: Option<serde_json::Value>,
}

/// One alert the webhook received, and what became of it.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WebhookDelivery {
    pub id: String,
    pub account_id: String,
    /// received, executing, filled, failed (read, but stopped) or rejected (couldn't be read).
    pub status: String,
    pub action: Option<String>,
    pub payload: Option<serde_json::Value>,
    pub result: Option<serde_json::Value>,
    pub error: Option<String>,
    pub received_at: String,
    pub done_at: Option<String>,
    pub latency_ms: Option<u64>,
}

// ── groups ───────────────────────────────────────────────────────────────────

/// How many lots an account in a group trades: what the alert says (for copying, the
/// master's lots), always the same, a multiple, or (copying) by balance against the master's.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "lowercase")]
pub enum Lots {
    Alert,
    Fixed { value: f64 },
    Times { value: f64 },
    Balance,
}

/// One account in a group. Off: it stays in the group with its settings and is skipped.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupAccount {
    pub account_id: String,
    pub name: String,
    pub enabled: bool,
    pub lots: Lots,
    /// Copy groups: copying to it pauses after it loses this much in a day.
    pub max_daily_loss: Option<f64>,
    /// Why OrderFill switched it off by itself, in plain words.
    pub paused_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupMaster {
    pub account_id: String,
    pub name: String,
}

/// A TradingView group (one URL, many accounts) or a copy group (a master, copied to the rest).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Group {
    pub id: String,
    pub name: String,
    /// `tradingview` or `copy`.
    pub kind: String,
    /// `on` or `paused`.
    pub state: String,
    /// TradingView groups: paste into every alert. A secret.
    pub url: Option<String>,
    pub settings: WebhookSettings,
    pub master: Option<GroupMaster>,
    pub practice: bool,
    pub copy_existing: bool,
    pub accounts: Vec<GroupAccount>,
    pub created_at: String,
}

/// A new group. `master_account_id` is required for a copy group.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NewGroup {
    pub name: String,
    /// `tradingview` or `copy`.
    pub kind: String,
    pub account_ids: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub master_account_id: Option<String>,
}

/// A change to a group. What isn't set is unchanged.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupChanges {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// `on` or `paused`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub practice: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub copy_existing: Option<bool>,
}

/// A change to one account in a group. `Some(None)` clears the loss limit.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupAccountChanges {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lots: Option<Lots>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_daily_loss: Option<Option<f64>>,
}

/// One master trade, copied to one account.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CopiedTrade {
    pub id: String,
    pub master_account_id: String,
    pub master_ticket: String,
    pub follower_account_id: String,
    pub follower_ticket: Option<String>,
    pub symbol: String,
    pub side: String,
    pub master_volume: f64,
    pub follower_volume: Option<f64>,
    /// open, closed, skipped (see `reason`), failed (the broker's reason), practice.
    pub state: String,
    pub reason: Option<String>,
    pub latency_ms: Option<i64>,
    pub opened_at: String,
    pub closed_at: Option<String>,
}

/// What a copy group did, in plain words.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CopyEvent {
    pub id: String,
    pub follower_account_id: Option<String>,
    pub master_ticket: Option<String>,
    pub kind: String,
    pub message: String,
    pub latency_ms: Option<i64>,
    pub at: String,
}
