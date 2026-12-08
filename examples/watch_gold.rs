//! Stream gold prices instead of polling for them.
//!
//!     ORDERFILL_API_KEY=of_live_… ACCOUNT_ID=… cargo run --example watch_gold

use orderfill::{OrderFillStream, Quote, StreamName, DEFAULT_STREAM_URL};

#[tokio::main]
async fn main() -> orderfill::Result<()> {
    let token = std::env::var("ORDERFILL_API_KEY").expect("set ORDERFILL_API_KEY");
    let account = std::env::var("ACCOUNT_ID").expect("set ACCOUNT_ID");

    let stream = OrderFillStream::open(token, DEFAULT_STREAM_URL).await?;
    let mut ticks = stream.watch(&account, StreamName::Ticks, Some("XAUUSD"), None).await?;
    while let Some(batch) = ticks.next::<Quote>().await {
        for quote in batch? {
            println!("{} {} {}", quote.symbol, quote.bid, quote.ask);
        }
    }
    Ok(())
}
