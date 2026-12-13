# orderfill

Trade your own MetaTrader account from anywhere, using canonical symbol names.

```rust
use orderfill::{Connect, OrderFill, PlaceOrder, Side};

let client = OrderFill::new(std::env::var("ORDERFILL_API_KEY")?);
let account = client.connect(Connect::new(login, password, server)).await?;

account.place_order(&PlaceOrder::market("XAUUSD", Side::Buy, 0.1), None).await?;

let mut ticks = account.ticks("XAUUSD").await?;
while let Some(tick) = ticks.next().await {
    println!("{} {}", tick.bid, tick.ask);
}
client.close().await;
```

`connect` adds the account (the same login again is the same account, never a duplicate) and
waits until it can trade: a cold start takes 20-40 seconds, a refused login fails at once with
`login_failed`, and past `Connect::timeout` (default 120 s) it fails with `Timeout`. What it
returns, a `ConnectedAccount`, has every account call below, its live feeds, and its state.
The feeds share one WebSocket per client, which reconnects and resubscribes by itself;
`client.close().await` stops everything.

`XAUUSD` does not exist on Exness; their symbol is `XAUUSDm`. Other brokers add `.p`, `.raw`
or a prefix. You write `XAUUSD` and OrderFill translates it against the symbols your account
actually has, which is the only list that is ever complete: availability differs between two
accounts on the *same* server, because it depends on the account's group.

```toml
[dependencies]
orderfill = "1"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

Async on Tokio, with `reqwest` and `tokio-tungstenite` over rustls. Every call returns
`orderfill::Result<T>`.

## Things worth knowing

**Every call that changes the account carries an idempotency key.** The client makes one if
you do not. If a connection drops and it retries, the same key returns the first result
rather than acting twice. Pass your own as the last argument, `Some("…")`, if you retry
across process restarts; `None` makes one.

**Orders use the open socket automatically.** `connect` opens the client's one socket, and a
connected account sends its trades over it once it is up. If the socket drops or times out
mid-call, the same call goes over REST with the same idempotency key, so it is never placed
twice. `OrderFill::transport(TradeTransport::Rest)` turns the socket off; `client.account(id)` and
all reads always use REST.

**Retries are only where they help.** Rate limits and server errors are retried with backoff,
honouring `Retry-After`. Refusals are not: the answer would not change. `Error::retryable()`
tells you which is which.

**Errors carry a hint.** `Error::hint()` says what to do. When a symbol is refused, it names
the call that lists the valid ones.

**Check `notice()` after connecting.** `Some` means the account was saved but cannot
connect yet. Show it to your user. `created()` is false when the login was already there.

**`ok == false` on an order result is the broker declining**, with its reason in `message`.
It is an `Ok`, not an `Err`: the request worked and the broker answered.

**A cold account takes 20-40 seconds** while its terminal starts; `connect` waits for it, and
the client's 90-second request timeout allows for it.

## Feeds and state

```rust
let mut positions = account.positions_feed().await?;   // Feed<Vec<Position>>: the whole open set per update
let mut fills = account.executions_feed().await?;      // Feed<Execution>
let mut orders = account.orders_feed().await?;         // Feed<Vec<Order>>
let mut balance = account.account_feed().await?;       // Feed<AccountSnapshot>
let mut every = account.ticks_with("EURUSD", TickOptions { latest: false, ..Default::default() }).await?;
```

`feed.next().await` is `None` once the feed is stopped (`feed.stop().await`, or drop it) or the
server ends it for good (account deleted, login refused). Tick feeds keep only the newest
unread tick while you are busy; `latest: false` keeps every one, up to 1 000. After a
reconnect the server sends the current positions, orders and balance first, so nothing that
changed while the connection was down is missed; an executions feed reads the fills it missed
over REST, without repeats.

`account.state()` is `Connecting`, `Ready`, `Degraded` (the engine is reconnecting to the
broker), `Reconnecting` (your connection is down), `Stale` or `Failed`.
`account.watch_state()` is a `tokio::sync::watch::Receiver` for its changes. A tick feed silent
for 60 s while the account is ready is subscribed again (`OrderFill::stale_after`).

The socket sends nothing for 60 s only when it is dead: it is closed and reopened. Reconnects
go on until `client.close()`, with full jitter from 0.5 s doubling to a 30 s cap; a rejected
token is the one thing not retried. Calls over the socket fail with `Timeout`.

## Reference

Every method is an operation in the OrderFill API contract, under the same name as in every
official SDK, in Rust's case.

**Brokers** (no key needed): `client.brokers().list(query)`, `.servers(slug)`, `.resolve(server)`.

**Accounts**

| Call | What it does |
|---|---|
| `client.connect(Connect::new(login, password, server))` | Add the account and wait until it can trade. Optional: `.platform(..)`, `.label(..)`, `.chart_symbol(..)`, `.transport(..)`, `.wait(false)`, `.timeout(..)`. |
| `client.add_account(&connect)` | Add it without waiting: `ConnectResult { account, notice, created }`. |
| `client.account(id)` | The same calls for an id you already know, without waiting. |
| `client.accounts()` | Accounts this key can act on. |
| `account.get()` / `account.disconnect()` | One account; remove it. |
| `account.capabilities()` | What its platform supports. Never connects the account. |
| `account.summary()` / `account.info()` | Balance, positions and orders; or just balance. |
| `account.health()` / `account.health_with(false)` | Connected to the broker and allowed to trade right now; `false` answers without logging the account in. |

`account` is `client.account(id)`.

**Reading**

| Call | What it does |
|---|---|
| `account.positions()` / `account.orders()` | Open positions; working orders. |
| `account.executions(&Range { from, to })` | Fills with commission, swap and fee; the last 24 hours by default. |
| `account.order_history(&Range { from, to })` | Finished orders (filled, cancelled, rejected, expired), newest last. |
| `account.quote(symbol)` | Latest bid and ask. |
| `account.candles(symbol, &CandlesQuery::latest(tf, n))` | The latest N candles; `CandlesQuery::range(tf).from(…)` for a range. Up to 5,000. |
| `account.instruments()` | Contract size, tick size and value, volume limits, swaps, and whether each symbol is tradable. |
| `account.margin_for(&MarginFor::new(symbol, side, volume))` | Margin an order would need. Needs only `read`. |
| `account.profit_for(&ProfitFor { … })` | Profit between two prices: size a stop from a risk amount. Needs only `read`. |

**Symbols**: `account.symbols(&SymbolsQuery { q, all })`, `account.resolve_symbol(name)`,
`account.set_symbol_override(name, Some(broker_symbol) | None)`.

**Trading**

| Call | What it does |
|---|---|
| `account.place_order(&PlaceOrder::market/limit/stop(…), key)` | Place an order. |
| `account.check_order(&order)` | What the broker would say, margin included. Needs only `read`. |
| `account.cancel_order(ticket, key)` | Cancel a working order. |
| `account.modify_order(ticket, &ModifyOrder::new().price(…).stop_loss_pips(…), key)` | Move a pending order's price or stops. |
| `account.modify_position(ticket, &ModifyPosition::new().stop_loss_pips(…), key)` | Move stops (price, `_pips` or `_percent`). |
| `account.close_position(ticket, &ClosePosition::all() / lots(…) / percent(…), key)` | Close all or part of a position. |
| `account.close_positions(&ClosePositions::new().symbol(…).filter(…).percent(…), key)` | Bulk close. |
| `account.close_all` / `close_profitable` / `close_losing(symbol, key)` | The same, by filter. |
| `account.set_symbol_map(&map)` | Your broker's spellings for canonical names, tried in order. Also `Connect { symbol_map, .. }`. |

A stop can be a price (`stop_loss`), a distance in pips (`stop_loss_pips`) or a percent of the entry price (`stop_loss_percent`); the same for take profit. Give each stop one way only. A close can be by lots or by percent, not both.

```rust
let order = PlaceOrder::market("XAUUSD", Side::Buy, 0.1).stop_loss_pips(20.0).take_profit_percent(1.0);
account.place_order(&order, None).await?;
account.close_position(&ticket, &ClosePosition::percent(50.0), None).await?; // half, rounded down to the lot step
```

**Team**: `client.team().get()`, `.mine()`, `.invite(email, Some(role) | None)`, `.revoke_invite(id)`,
`.accept(token)`, `.set_role(user_id, role)`, `.remove(user_id)`, `.invoices()`.
`client.keys()` needs a signed-in session: a key cannot manage keys.

## Advanced

The pieces `connect` is made of stay available: `client.account(id)` for an id you already
have (nothing waits, nothing streams), and `OrderFillStream` for a socket of your own.

```rust
use orderfill::{OrderFillStream, Quote, StreamName, DEFAULT_STREAM_URL};

let stream = OrderFillStream::open(token, DEFAULT_STREAM_URL).await?;
let mut ticks = stream.watch(&account_id, StreamName::Ticks, Some("XAUUSD"), None).await?;
while let Some(batch) = ticks.next::<Quote>().await {
    for quote in batch? { println!("{} {}", quote.bid, quote.ask); }
}
```

It reconnects and resubscribes like the client's socket (same `StreamOptions`), and a
`Subscription` hands over batches of raw items, so it does not de-duplicate fills or track state.
Per-order `magic` and `comment` are on `PlaceOrder`, `Position`, `Order`, `Execution` and
`HistoricalOrder`.

## Examples

`cargo run --example first_order`, `close_the_losers`, `watch_gold`, `every_symbol`.


## Install

```sh
cargo add orderfill
```

## Help

Docs: <https://docs.orderfill.trade>. Questions and problems: <support@orderfill.trade>.

## Licence

[PolyForm Shield 1.0.0](LICENSE). Use it in your own bots and products, including paid ones.
You may not use it to build or run something that competes with OrderFill.
