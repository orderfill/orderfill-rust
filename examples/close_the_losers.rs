//! Close every losing position on one account.
//!
//!     ORDERFILL_API_KEY=of_live_… ACCOUNT_ID=… cargo run --example close_the_losers

use orderfill::OrderFill;

#[tokio::main]
async fn main() -> orderfill::Result<()> {
    let client = OrderFill::new(std::env::var("ORDERFILL_API_KEY").expect("set ORDERFILL_API_KEY"));
    let account = client.account(std::env::var("ACCOUNT_ID").expect("set ACCOUNT_ID"));

    let summary = account
        .close_losing(None, None)
        .await?;
    println!("closed {} of {}", summary.closed, summary.requested);

    // Pending closes were accepted by the broker and not yet confirmed. They are
    // not failures; look again in a moment rather than retrying them.
    if !summary.pending.is_empty() {
        println!("awaiting confirmation: {}", summary.pending.join(", "));
    }
    for failure in &summary.failures {
        eprintln!("ticket {}: {}", failure.ticket, failure.message);
    }
    Ok(())
}
