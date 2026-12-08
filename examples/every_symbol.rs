//! Trade an instrument no canonical name covers, by its broker name.
//!
//!     ORDERFILL_API_KEY=of_live_… ACCOUNT_ID=… cargo run --example every_symbol -- "Some Index"

use orderfill::{OrderFill, PlaceOrder, Side, SymbolsQuery};

#[tokio::main]
async fn main() -> orderfill::Result<()> {
    let client = OrderFill::new(std::env::var("ORDERFILL_API_KEY").expect("set ORDERFILL_API_KEY"));
    let account = client.account(std::env::var("ACCOUNT_ID").expect("set ACCOUNT_ID"));
    let wanted = std::env::args().nth(1).unwrap_or_default();

    // `all` lists everything the account has, including symbols with no canonical
    // name (canonical is None). `q` narrows it by either name.
    let listing = account.symbols(&SymbolsQuery { q: Some(wanted.clone()), all: true }).await?;
    for s in &listing.symbols {
        let name = s.canonical.as_deref().unwrap_or("(no canonical name)");
        println!("{name} → {}{}", s.broker_symbol, if s.tradable { "" } else { " (not tradable now)" });
    }

    if let Some(exact) = listing.symbols.iter().find(|s| s.broker_symbol == wanted && s.tradable) {
        // The broker's exact name is accepted. A near miss is refused, not guessed.
        println!("{:?}", account.place_order(&PlaceOrder::market(&exact.broker_symbol, Side::Buy, 0.01), None).await?);
    }
    Ok(())
}
