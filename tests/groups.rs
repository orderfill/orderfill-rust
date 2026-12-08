//! Groups on the wire: lot rules are tagged by `mode`, a loss limit can be cleared,
//! and a group reads with its master and accounts.
use orderfill::{Group, GroupAccountChanges, Lots, NewGroup};

#[test]
fn lot_rules_are_tagged_by_mode() {
    assert_eq!(serde_json::to_value(Lots::Times { value: 2.0 }).unwrap(), serde_json::json!({ "mode": "times", "value": 2.0 }));
    assert_eq!(serde_json::to_value(Lots::Balance).unwrap(), serde_json::json!({ "mode": "balance" }));
}

#[test]
fn account_changes_send_only_what_changes_and_can_clear_the_limit() {
    let changes = GroupAccountChanges { enabled: Some(false), max_daily_loss: Some(None), ..Default::default() };
    assert_eq!(serde_json::to_value(&changes).unwrap(), serde_json::json!({ "enabled": false, "maxDailyLoss": null }));
}

#[test]
fn a_new_copy_group_names_its_master() {
    let group = NewGroup { name: "Copy main".into(), kind: "copy".into(), account_ids: vec!["f".into()], master_account_id: Some("m".into()) };
    assert_eq!(
        serde_json::to_value(&group).unwrap(),
        serde_json::json!({ "name": "Copy main", "kind": "copy", "accountIds": ["f"], "masterAccountId": "m" })
    );
}

#[test]
fn a_group_reads_with_its_master_and_accounts() {
    let group: Group = serde_json::from_value(serde_json::json!({
        "id": "g1", "name": "Copy main", "kind": "copy", "state": "on", "url": null,
        "settings": { "defaultVolume": null, "maxVolume": null, "closeOpposite": true, "symbols": {} },
        "master": { "accountId": "m", "name": "Main" }, "practice": false, "copyExisting": false,
        "accounts": [{ "accountId": "f", "name": "Prop", "enabled": true, "lots": { "mode": "fixed", "value": 0.05 }, "maxDailyLoss": 500.0, "pausedReason": null }],
        "createdAt": "2026-11-29T00:00:00Z"
    }))
    .unwrap();
    assert_eq!(group.master.unwrap().name, "Main");
    assert_eq!(group.accounts[0].lots, Lots::Fixed { value: 0.05 });
}
