//! `client.connect()` and its feeds against a stand-in OrderFill (REST and WebSocket on one
//! port), for what spec §10 promises: one connect, the same account again, a wait that ends
//! in ready or login_failed, and feeds that outlive a dropped connection.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use orderfill::{AccountState, Connect, ErrorCode, OrderFill, PlaceOrder, Side, StreamOptions, TradeTransport};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

const ID: &str = "7d0c1b2a-0000-4000-8000-000000000000";

#[derive(Default)]
struct World {
    created: bool,
    health: VecDeque<(u16, String)>,
    sockets: Vec<mpsc::UnboundedSender<Option<String>>>,
    connections: usize,
    frames: Vec<Value>,
    positions: Vec<Value>,
    paths: Vec<String>,
    ws_orders: Vec<Value>,
    rest_keys: Vec<String>,
    drop_on_order: bool,
}

type Shared = Arc<Mutex<World>>;

fn account() -> Value {
    json!({ "id": ID, "platform": "mt5", "login": "49867700", "server": "HFMarketsGlobal-Demo", "transport": "auto", "label": null, "status": "active", "chartSymbol": null })
}

async fn http(mut socket: TcpStream, world: Shared) {
    let mut raw = Vec::new();
    let mut buffer = [0u8; 4096];
    loop {
        let n = socket.read(&mut buffer).await.unwrap_or(0);
        if n == 0 {
            return;
        }
        raw.extend_from_slice(&buffer[..n]);
        let text = String::from_utf8_lossy(&raw);
        if let Some(end) = text.find("\r\n\r\n") {
            let length = text[..end]
                .lines()
                .find_map(|l| l.to_lowercase().strip_prefix("content-length: ").map(|v| v.trim().parse::<usize>().unwrap()))
                .unwrap_or(0);
            if raw.len() >= end + 4 + length {
                break;
            }
        }
    }
    let text = String::from_utf8_lossy(&raw).to_string();
    let line = text.lines().next().unwrap().to_string();
    let (method, rest) = line.split_once(' ').unwrap();
    let path = rest.split(' ').next().unwrap().split('?').next().unwrap().to_string();
    let (status, body) = {
        let mut w = world.lock().unwrap();
        w.paths.push(format!("{method} {path}"));
        if method == "POST" && path == "/v1/accounts" {
            let again = std::mem::replace(&mut w.created, true);
            (if again { 200 } else { 201 }, json!({ "account": account(), "notice": null, "created": !again }).to_string())
        } else if path == format!("/v1/accounts/{ID}/health") {
            w.health.pop_front().unwrap_or((
                200,
                json!({ "health": { "connected": true, "tradeAllowed": true, "pingMs": 30, "build": 5000, "state": "READY" } }).to_string(),
            ))
        } else if method == "POST" && path == format!("/v1/accounts/{ID}/orders") {
            let key = text.lines().find_map(|l| l.to_lowercase().strip_prefix("idempotency-key: ").map(|v| v.trim().to_string())).unwrap_or_default();
            w.rest_keys.push(key);
            (200, json!({ "result": { "ok": true, "ticket": "rest-1", "price": 1.1, "message": "" } }).to_string())
        } else if method == "GET" && path == format!("/v1/accounts/{ID}") {
            // After the login the broker's name is known (an empty label is filled from it).
            let mut fresh = account();
            fresh["label"] = json!("JOHN DOE");
            (200, json!({ "account": fresh }).to_string())
        } else if path == format!("/v1/accounts/{ID}/executions") {
            (200, json!({ "executions": [] }).to_string())
        } else {
            (404, json!({ "error": "not_found", "message": "no" }).to_string())
        }
    };
    let reply = format!(
        "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = socket.write_all(reply.as_bytes()).await;
}

async fn websocket(socket: TcpStream, world: Shared) {
    let Ok(ws) = tokio_tungstenite::accept_async(socket).await else { return };
    let (mut write, mut read) = ws.split();
    let (control, mut commands) = mpsc::unbounded_channel::<Option<String>>();
    {
        let mut w = world.lock().unwrap();
        w.connections += 1;
        w.sockets.push(control);
    }
    let _ = write.send(Message::Text(json!({ "jsonrpc": "2.0", "method": "connection.ready", "params": { "canTrade": true } }).to_string())).await;
    loop {
        tokio::select! {
            command = commands.recv() => match command {
                Some(Some(frame)) => { let _ = write.send(Message::Text(frame)).await; }
                _ => return, // None: drop the connection
            },
            message = read.next() => {
                let text = match message {
                    Some(Ok(Message::Text(text))) => text,
                    Some(Ok(_)) => continue,
                    _ => return,
                };
                let frame: Value = serde_json::from_str(&text).unwrap();
                let positions = {
                    let mut w = world.lock().unwrap();
                    w.frames.push(frame.clone());
                    w.positions.clone()
                };
                let id = frame["id"].clone();
                if frame["method"] == "subscribe" {
                    let (account_id, stream, params) = (&frame["params"]["accountId"], frame["params"]["stream"].as_str().unwrap(), &frame["params"]["params"]);
                    let sub = match params["symbol"].as_str() {
                        Some(symbol) => format!("{}:{stream}:{symbol}", account_id.as_str().unwrap()),
                        None => format!("{}:{stream}", account_id.as_str().unwrap()),
                    };
                    let _ = write.send(Message::Text(json!({ "jsonrpc": "2.0", "id": id, "result": { "subscription": sub, "alreadySubscribed": false } }).to_string())).await;
                    // The server's current state on every subscribe (spec §10.2).
                    if stream == "positions" {
                        let data = json!({ "jsonrpc": "2.0", "method": "stream.data", "params": { "subscription": sub, "accountId": account_id, "stream": stream, "items": positions } });
                        let _ = write.send(Message::Text(data.to_string())).await;
                    }
                } else if frame["method"] == "orders.place" {
                    let drop = {
                        let mut w = world.lock().unwrap();
                        w.ws_orders.push(frame["params"].clone());
                        w.drop_on_order
                    };
                    if drop {
                        return; // closed mid-order: no answer
                    }
                    let result = json!({ "result": { "ok": true, "ticket": "ws-1", "price": 1.1, "message": "", "timings": { "totalMs": 5.0, "platformMs": 1.0, "engineMs": 2.0, "brokerMs": 2.0 } } });
                    let _ = write.send(Message::Text(json!({ "jsonrpc": "2.0", "id": id, "result": result }).to_string())).await;
                } else {
                    let _ = write.send(Message::Text(json!({ "jsonrpc": "2.0", "id": id, "result": { "ok": true } }).to_string())).await;
                }
            }
        }
    }
}

async fn stand_in() -> (String, Shared) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    let world: Shared = Arc::new(Mutex::new(World { positions: vec![json!({ "ticket": "1", "symbol": "EURUSD", "brokerSymbol": "EURUSD", "side": "buy", "volume": 0.01, "openPrice": 1.1, "currentPrice": 1.1, "stopLoss": null, "takeProfit": null, "profit": 0, "swap": 0, "openedAt": 1 })], ..Default::default() }));
    let shared = world.clone();
    tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let mut head = [0u8; 512];
            let n = socket.peek(&mut head).await.unwrap_or(0);
            let world = shared.clone();
            if String::from_utf8_lossy(&head[..n]).starts_with("GET /v1/ws") {
                tokio::spawn(websocket(socket, world));
            } else {
                tokio::spawn(http(socket, world));
            }
        }
    });
    (base, world)
}

fn send_all(world: &Shared, frame: Value) {
    for socket in world.lock().unwrap().sockets.iter() {
        let _ = socket.send(Some(frame.to_string()));
    }
}

fn drop_sockets(world: &Shared) {
    for socket in world.lock().unwrap().sockets.drain(..) {
        let _ = socket.send(None);
    }
}

fn tick(world: &Shared, bid: f64) {
    let items = json!([{ "symbol": "EURUSD", "brokerSymbol": "EURUSD", "bid": bid, "ask": bid + 0.0002, "time": 1 }]);
    send_all(world, json!({ "jsonrpc": "2.0", "method": "stream.data", "params": { "subscription": format!("{ID}:ticks:EURUSD"), "accountId": ID, "stream": "ticks", "items": items } }));
}

async fn until(what: &str, mut check: impl FnMut() -> bool) {
    for _ in 0..300 {
        if check() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for {what}");
}

fn subscribes(world: &Shared, stream: &str) -> usize {
    world.lock().unwrap().frames.iter().filter(|f| f["method"] == "subscribe" && f["params"]["stream"] == stream).count()
}

fn quick() -> StreamOptions {
    StreamOptions { backoff_base: Duration::from_millis(20), backoff_cap: Duration::from_millis(50), ..Default::default() }
}

fn input() -> Connect {
    Connect::new("49867700", "pw", "HFMarketsGlobal-Demo").poll_interval(Duration::from_millis(10))
}

#[tokio::test]
async fn connect_twice_is_the_same_account_and_waits_until_it_can_trade() {
    let (base, world) = stand_in().await;
    let off = json!({ "health": { "connected": false, "tradeAllowed": false, "pingMs": null, "build": 0, "state": "INITIALIZING" } }).to_string();
    world.lock().unwrap().health = VecDeque::from([(200, off.clone()), (200, off)]);
    let client = OrderFill::with_base_url("t", base);

    let first = client.connect(input()).await.unwrap();
    assert!(first.created());
    assert_eq!(first.state(), AccountState::Ready);
    assert!(world.lock().unwrap().health.is_empty(), "it asked until connected");
    let health_calls = world.lock().unwrap().paths.iter().filter(|p| p.ends_with("/health")).count();
    assert_eq!(health_calls, 3);

    let again = client.connect(input()).await.unwrap();
    assert_eq!(again.id(), first.id());
    assert!(!again.created());
    assert_eq!(again.account().login, "49867700");
    client.close().await;
}

#[tokio::test]
async fn connect_hands_back_the_account_as_it_is_after_the_login() {
    let (base, _world) = stand_in().await;
    let client = OrderFill::with_base_url("t", base);
    let account = client.connect(input()).await.unwrap();
    assert_eq!(account.account().label.as_deref(), Some("JOHN DOE"));
    client.close().await;
}

#[tokio::test]
async fn a_login_the_broker_refuses_fails_at_once_with_login_failed() {
    let (base, world) = stand_in().await;
    world.lock().unwrap().health = VecDeque::from([(409, json!({ "error": "login_failed", "message": "Invalid account" }).to_string())]);
    let client = OrderFill::with_base_url("t", base);
    let error = client.connect(input()).await.err().unwrap();
    assert_eq!(error.code, ErrorCode::LoginFailed);
    assert_eq!(world.lock().unwrap().paths.iter().filter(|p| p.ends_with("/health")).count(), 1);
}

#[tokio::test]
async fn connect_times_out_while_the_account_never_connects() {
    let (base, world) = stand_in().await;
    let off = json!({ "health": { "connected": false, "tradeAllowed": false, "pingMs": null, "build": 0, "state": "INITIALIZING" } }).to_string();
    world.lock().unwrap().health = VecDeque::from(vec![(200, off); 1000]);
    let client = OrderFill::with_base_url("t", base);
    let error = client.connect(input().timeout(Duration::from_millis(100))).await.err().unwrap();
    assert_eq!(error.code, ErrorCode::Timeout);
    assert!(error.retryable());
}

#[tokio::test]
async fn a_dropped_connection_reconnects_resubscribes_and_sends_the_positions_again() {
    let (base, world) = stand_in().await;
    let client = OrderFill::with_base_url("t", base).stream_options(quick());
    let account = client.connect(input()).await.unwrap();

    let mut changes = account.watch_state();
    let states = Arc::new(Mutex::new(Vec::new()));
    let seen = states.clone();
    tokio::spawn(async move {
        while changes.changed().await.is_ok() {
            seen.lock().unwrap().push(changes.borrow_and_update().as_str());
        }
    });

    let mut positions = account.positions_feed().await.unwrap();
    let mut ticks = account.ticks("EURUSD").await.unwrap();
    let first = positions.next().await.unwrap();
    assert_eq!(first[0].ticket, "1");

    world.lock().unwrap().positions = vec![json!({ "ticket": "2", "symbol": "EURUSD", "brokerSymbol": "EURUSD", "side": "sell", "volume": 0.01, "openPrice": 1.1, "currentPrice": 1.1, "stopLoss": null, "takeProfit": null, "profit": 0, "swap": 0, "openedAt": 1 })];
    drop_sockets(&world);

    let second = tokio::time::timeout(Duration::from_secs(5), positions.next()).await.unwrap().unwrap();
    assert_eq!(second[0].ticket, "2", "what changed while it was down arrives with the snapshot");
    until("the ticks to be subscribed again", || subscribes(&world, "ticks") == 2).await;
    tick(&world, 1.3);
    let heard = tokio::time::timeout(Duration::from_secs(5), ticks.next()).await.unwrap().unwrap();
    assert_eq!(heard.bid, 1.3);
    until("the state to settle", || states.lock().unwrap().len() >= 2).await;
    assert_eq!(*states.lock().unwrap(), vec!["reconnecting", "ready"]);
    client.close().await;
}

#[tokio::test]
async fn close_during_backoff_opens_no_new_socket() {
    let (base, world) = stand_in().await;
    // An hour of backoff: the reconnect is pending for the whole test.
    let slow = StreamOptions { backoff_base: Duration::from_secs(3600), backoff_cap: Duration::from_secs(3600), ..Default::default() };
    let client = OrderFill::with_base_url("t", base).stream_options(slow);
    let account = client.connect(input()).await.unwrap();
    let _ticks = account.ticks("EURUSD").await.unwrap();
    assert_eq!(world.lock().unwrap().connections, 1);

    drop_sockets(&world);
    tokio::time::sleep(Duration::from_millis(100)).await;
    client.close().await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(world.lock().unwrap().connections, 1);
    assert_eq!(client.connect(input()).await.err().unwrap().code, ErrorCode::Closed);
}

#[tokio::test]
async fn a_silent_tick_feed_is_resubscribed_and_goes_stale_then_back() {
    let (base, world) = stand_in().await;
    let client = OrderFill::with_base_url("t", base).stale_after(Duration::from_millis(150));
    let account = client.connect(input()).await.unwrap();
    let mut ticks = account.ticks("EURUSD").await.unwrap();
    assert_eq!(subscribes(&world, "ticks"), 1);

    until("the silent feed to be subscribed again", || subscribes(&world, "ticks") >= 2).await;
    assert_eq!(account.state(), AccountState::Stale);

    tick(&world, 1.5);
    assert_eq!(tokio::time::timeout(Duration::from_secs(5), ticks.next()).await.unwrap().unwrap().bid, 1.5);
    assert_eq!(account.state(), AccountState::Ready);
    client.close().await;
}

#[tokio::test]
async fn an_idle_socket_is_closed_and_reconnected() {
    let (base, world) = stand_in().await;
    let opts = StreamOptions { idle_timeout: Duration::from_millis(150), ..quick() };
    let client = OrderFill::with_base_url("t", base).stream_options(opts);
    let account = client.connect(input()).await.unwrap();
    let _ticks = account.ticks("EURUSD").await.unwrap();
    until("a second connection", || world.lock().unwrap().connections >= 2).await;
    until("the feed to be subscribed again", || subscribes(&world, "ticks") >= 2).await;
    client.close().await;
}

#[tokio::test]
async fn tick_feeds_keep_the_latest_unread_tick_unless_asked_otherwise() {
    let (base, world) = stand_in().await;
    let client = OrderFill::with_base_url("t", base);
    let account = client.connect(input()).await.unwrap();
    let mut latest = account.ticks("EURUSD").await.unwrap();
    tick(&world, 1.1);
    tick(&world, 1.2);
    tick(&world, 1.3);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(latest.next().await.unwrap().bid, 1.3);
    latest.stop().await;
    assert!(latest.next().await.is_none(), "a stopped feed ends its loop");
    client.close().await;
}

fn buy() -> PlaceOrder {
    PlaceOrder::market("EURUSD", Side::Buy, 0.01)
}

#[tokio::test]
async fn an_order_goes_over_the_socket_when_open_and_over_rest_when_the_client_says_so() {
    let (base, world) = stand_in().await;
    let client = OrderFill::with_base_url("t", base.clone());
    let account = client.connect(input()).await.unwrap();
    until("connect to open the socket", || world.lock().unwrap().connections == 1).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let order = account.place_order(&buy(), None).await.unwrap();
    assert_eq!(order.ticket.as_deref(), Some("ws-1"));
    assert_eq!(order.timings.unwrap().engine_ms, 2.0);
    {
        let w = world.lock().unwrap();
        assert!(w.rest_keys.is_empty());
        assert_eq!(w.ws_orders[0]["accountId"], ID);
        assert!(w.ws_orders[0]["idempotencyKey"].is_string());
    }
    // client.account(id) never uses the socket.
    assert_eq!(client.account(ID).place_order(&buy(), None).await.unwrap().ticket.as_deref(), Some("rest-1"));
    client.close().await;

    let plain = OrderFill::with_base_url("t", base).transport(TradeTransport::Rest);
    let account = plain.connect(input()).await.unwrap();
    assert_eq!(account.place_order(&buy(), None).await.unwrap().ticket.as_deref(), Some("rest-1"));
    assert_eq!(world.lock().unwrap().connections, 1, "REST only opens no socket");
    plain.close().await;
}

#[tokio::test]
async fn a_socket_that_dies_mid_order_is_retried_over_rest_with_the_same_key() {
    let (base, world) = stand_in().await;
    let client = OrderFill::with_base_url("t", base);
    let account = client.connect(input()).await.unwrap();
    until("connect to open the socket", || world.lock().unwrap().connections == 1).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    world.lock().unwrap().drop_on_order = true;
    let order = account.place_order(&buy(), None).await.unwrap();
    assert_eq!(order.ticket.as_deref(), Some("rest-1"));
    let w = world.lock().unwrap();
    assert_eq!(w.ws_orders.len(), 1);
    assert_eq!(w.rest_keys.len(), 1);
    assert_eq!(w.rest_keys[0], w.ws_orders[0]["idempotencyKey"].as_str().unwrap());
    drop(w);
    client.close().await;
}
