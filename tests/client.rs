//! The client against a tiny scripted HTTP server. What is worth testing here is
//! what the client adds on top of the API: keys it makes itself, retries that are
//! safe, and errors that carry the server's hint.

use std::sync::{Arc, Mutex};

use orderfill::{AccountChanges, CloseFilter, ClosePosition, ClosePositions, ErrorCode, ModifyPosition, OrderFill, PlaceOrder, Side, Transport};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[derive(Debug, Clone)]
struct Seen {
    request_line: String,
    headers: Vec<(String, String)>,
    body: String,
}

impl Seen {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(k, _)| k == name).map(|(_, v)| v.as_str())
    }
}

/// Serves `responses` in order, one per request, and records what arrived. Status 0
/// reads the request and hangs up without answering: a dropped connection.
async fn server(responses: Vec<(u16, &'static str)>) -> (String, Arc<Mutex<Vec<Seen>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    tokio::spawn(async move {
        for (status, body) in responses {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut raw = Vec::new();
            let mut buffer = [0u8; 4096];
            loop {
                let n = socket.read(&mut buffer).await.unwrap();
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
            let (head, body_in) = text.split_once("\r\n\r\n").unwrap();
            let mut lines = head.lines();
            let request_line = lines.next().unwrap().to_string();
            let headers = lines
                .filter_map(|l| l.split_once(": "))
                .map(|(k, v)| (k.to_lowercase(), v.to_string()))
                .collect();
            log.lock().unwrap().push(Seen { request_line, headers, body: body_in.to_string() });
            if status == 0 {
                drop(socket);
                continue;
            }
            let reply = format!(
                "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(reply.as_bytes()).await.unwrap();
        }
    });
    (url, seen)
}

const RESULT: &str = r#"{"result":{"ok":true,"ticket":"1","price":2400.0,"message":"done"}}"#;

#[tokio::test]
async fn orders_go_out_camel_case_with_a_key() {
    let (url, seen) = server(vec![(200, RESULT)]).await;
    let client = OrderFill::with_base_url("of_live_deadbeef_secret", url);
    let result = client.account("acc-1").place_order(&PlaceOrder::market("XAUUSD", Side::Buy, 0.1).stop_loss(2300.0), None).await.unwrap();
    assert!(result.ok);
    let seen = seen.lock().unwrap();
    assert!(seen[0].request_line.starts_with("POST /v1/accounts/acc-1/orders"));
    assert!(seen[0].header("idempotency-key").is_some());
    let body: serde_json::Value = serde_json::from_str(&seen[0].body).unwrap();
    assert_eq!(body["stopLoss"], 2300.0);
    assert_eq!(body["kind"], "market");
}

#[tokio::test]
async fn every_call_that_changes_the_account_carries_a_key() {
    let summary = r#"{"result":{"ok":true,"requested":0,"closed":0,"pending":[],"failures":[],"message":"closed 0/0"}}"#;
    let (url, seen) = server(vec![(200, RESULT), (200, RESULT), (200, RESULT), (200, summary)]).await;
    let client = OrderFill::with_base_url("k", url);
    let account = client.account("acc-1");
    account.cancel_order("9", None).await.unwrap();
    account.modify_position("9", &ModifyPosition::new().stop_loss(1.0), None).await.unwrap();
    account.close_position("9", &ClosePosition::lots(0.05), None).await.unwrap();
    account.close_positions(&ClosePositions::new().filter(CloseFilter::Losing), None).await.unwrap();
    let seen = seen.lock().unwrap();
    assert!(seen.iter().all(|s| s.header("idempotency-key").is_some()));
    assert!(seen[2].request_line.contains("volume=0.05"));
    assert!(seen[3].request_line.contains("filter=losing"));
}

#[tokio::test]
async fn stops_in_pips_and_percent_and_closing_by_percent_reach_the_server() {
    let summary = r#"{"result":{"ok":true,"requested":0,"closed":0,"pending":[],"failures":[],"message":"closed 0/0"}}"#;
    let (url, seen) = server(vec![(200, RESULT), (200, RESULT), (200, RESULT), (200, summary)]).await;
    let account = OrderFill::with_base_url("k", url).account("acc-1");
    let order = PlaceOrder::market("XAUUSD", Side::Buy, 0.1).stop_loss_pips(20.0).take_profit_percent(1.0);
    account.place_order(&order, None).await.unwrap();
    account.modify_position("9", &ModifyPosition::new().stop_loss_pips(15.0), None).await.unwrap();
    account.close_position("9", &ClosePosition::percent(50.0), None).await.unwrap();
    account.close_positions(&ClosePositions::new().symbol("XAUUSD").percent(50.0), None).await.unwrap();
    let seen = seen.lock().unwrap();
    let placed: serde_json::Value = serde_json::from_str(&seen[0].body).unwrap();
    assert_eq!(placed["stopLossPips"], 20.0);
    assert_eq!(placed["takeProfitPercent"], 1.0);
    let modified: serde_json::Value = serde_json::from_str(&seen[1].body).unwrap();
    assert_eq!(modified, serde_json::json!({ "stopLossPips": 15.0 }));
    assert!(seen[2].request_line.contains("percent=50"));
    assert!(seen[3].request_line.contains("percent=50") && seen[3].request_line.contains("symbol=XAUUSD"));
}

#[tokio::test]
async fn not_supported_is_not_retried() {
    let (url, seen) = server(vec![(501, r#"{"error":"not_supported","message":"no","details":{"capability":"quotes"}}"#)]).await;
    let error = OrderFill::with_base_url("k", url).account("acc-1").quote("XAUUSD").await.unwrap_err();
    assert_eq!(error.code, ErrorCode::NotSupported);
    assert_eq!(seen.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn upstream_failure_is_retried_with_the_same_key() {
    let (url, seen) = server(vec![(502, r#"{"error":"upstream_failed","message":"hiccup"}"#), (200, RESULT)]).await;
    OrderFill::with_base_url("k", url).account("acc-1").place_order(&PlaceOrder::market("XAUUSD", Side::Buy, 0.1), None).await.unwrap();
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0].header("idempotency-key"), seen[1].header("idempotency-key"));
}

#[tokio::test]
async fn errors_carry_the_hint() {
    let (url, _) = server(vec![(400, r#"{"error":"bad_request","message":"NZDCAD is not available","details":{"hint":"call symbols()"},"requestId":"r1"}"#)]).await;
    let error = OrderFill::with_base_url("k", url).account("acc-1").place_order(&PlaceOrder::market("NZDCAD", Side::Buy, 0.1), None).await.unwrap_err();
    assert_eq!(error.hint(), Some("call symbols()"));
    assert_eq!(error.request_id.as_deref(), Some("r1"));
}

#[tokio::test]
async fn a_dropped_connection_is_retried_with_the_same_key() {
    // The order may have reached the server before the connection dropped; the retry
    // must carry the same key so the server replays it instead of placing another.
    let (url, seen) = server(vec![(0, ""), (200, RESULT)]).await;
    let client = OrderFill::with_base_url("of_live_deadbeef_secret", url);
    let result = client.account("acc-1").place_order(&PlaceOrder::market("EURUSD", Side::Buy, 0.01), None).await.unwrap();
    assert!(result.ok);
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0].header("idempotency-key"), seen[1].header("idempotency-key"));
}

#[tokio::test]
async fn update_patches_only_what_changes() {
    let account = r#"{"account":{"id":"acc-1","platform":"mt5","login":"1","server":"S","transport":"ea","label":"Prop","status":"active","chartSymbol":null}}"#;
    let (url, seen) = server(vec![(200, account)]).await;
    let client = OrderFill::with_base_url("k", url);
    let changes = AccountChanges { label: Some("Prop".into()), transport: Some(Transport::Ea), ..Default::default() };
    let result = client.account("acc-1").update(&changes).await.unwrap();
    assert_eq!(result.label.as_deref(), Some("Prop"));
    let seen = seen.lock().unwrap();
    assert!(seen[0].request_line.starts_with("PATCH /v1/accounts/acc-1"));
    let body: serde_json::Value = serde_json::from_str(&seen[0].body).unwrap();
    assert_eq!(body, serde_json::json!({"label": "Prop", "transport": "ea"}));
}

#[tokio::test]
async fn order_history_and_health_without_waking() {
    let history = r#"{"orders":[{"ticket":"5","positionTicket":null,"symbol":"EURUSD","brokerSymbol":"EURUSD","side":"buy","kind":"limit","volume":0.1,"price":1.1,"stopLoss":null,"takeProfit":null,"state":"cancelled","placedAt":1,"doneAt":2,"magic":20250101,"comment":"x","future":true}]}"#;
    let health = r#"{"health":{"connected":false,"tradeAllowed":false,"pingMs":null,"build":0,"state":"CLOSED"}}"#;
    let (url, seen) = server(vec![(200, history), (200, health)]).await;
    let account = OrderFill::with_base_url("k", url).account("acc-1");
    let orders = account.order_history(&Default::default()).await.unwrap();
    assert_eq!((orders[0].state.as_str(), orders[0].magic, orders[0].done_at), ("cancelled", 20250101, Some(2)));
    assert_eq!(account.health_with(false).await.unwrap().state.as_deref(), Some("CLOSED"));
    let seen = seen.lock().unwrap();
    assert!(seen[0].request_line.starts_with("GET /v1/accounts/acc-1/orders/history"));
    assert!(seen[1].request_line.contains("health?wake=false"));
}

#[test]
fn older_servers_still_parse() {
    let position = r#"{"ticket":"1","symbol":"A","brokerSymbol":"A","side":"buy","volume":1,"openPrice":1,"currentPrice":1,"stopLoss":null,"takeProfit":null,"profit":0,"swap":0,"openedAt":1}"#;
    let position: orderfill::Position = serde_json::from_str(position).unwrap();
    assert_eq!((position.magic, position.comment.as_str()), (0, ""));
    let quote: orderfill::Quote = serde_json::from_str(r#"{"symbol":"A","brokerSymbol":"A","bid":1,"ask":2,"time":3}"#).unwrap();
    assert!(!quote.approximate_time);
}
