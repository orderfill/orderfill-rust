//! The webhook settings body: only what changes is sent, `Some(None)` clears a lot
//! size (sent as null), and TradingView symbol names keep their case.
use orderfill::{Webhook, WebhookSettingsChanges};

#[test]
fn settings_changes_send_only_what_changes() {
    let changes = WebhookSettingsChanges {
        default_volume: Some(None),
        symbols: Some([("NAS100USD".to_string(), "US100".to_string())].into_iter().collect()),
        ..Default::default()
    };
    let body = serde_json::to_value(&changes).unwrap();
    assert_eq!(body, serde_json::json!({ "defaultVolume": null, "symbols": { "NAS100USD": "US100" } }));
}

#[test]
fn a_webhook_reads_with_its_settings_and_messages() {
    let hook: Webhook = serde_json::from_value(serde_json::json!({
        "enabled": true,
        "url": "https://api.orderfill.trade/v1/hooks/tv/of_wh_x",
        "settings": { "defaultVolume": null, "maxVolume": 1.0, "closeOpposite": true, "symbols": {} },
        "messages": { "buy": "buy {{ticker}}", "sell": "sell {{ticker}}", "closeAll": "close_all {{ticker}}" },
        "example": null,
        "somethingNewer": 1
    }))
    .unwrap();
    assert_eq!(hook.messages.unwrap().close_all, "close_all {{ticker}}");
    assert_eq!(hook.settings.max_volume, Some(1.0));
}
