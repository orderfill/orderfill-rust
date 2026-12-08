//! Connect an account, check an order, place it, read it back.
//!
//!     ORDERFILL_API_KEY=of_live_… MT5_LOGIN=… MT5_PASSWORD=… MT5_SERVER=Exness-MT5Trial9 \
//!         cargo run --example first_order

use orderfill::{Connect, OrderFill, PlaceOrder, Side};

#[tokio::main]
async fn main() -> orderfill::Result<()> {
    let env = |name: &str| std::env::var(name).unwrap_or_else(|_| panic!("set {name}"));
    let client = OrderFill::new(env("ORDERFILL_API_KEY"));

    // Adds the account and waits until it can trade (20–40 seconds on a cold start).
    let gold = client.connect(Connect::new(env("MT5_LOGIN"), env("MT5_PASSWORD"), env("MT5_SERVER"))).await?;
    if let Some(notice) = gold.notice() {
        println!("{notice}"); // saved, but it cannot connect yet: tell your user
    }

    let order = PlaceOrder::market("XAUUSD", Side::Buy, 0.01);
    let check = gold.check_order(&order).await?;
    println!("margin needed: {:?} ({})", check.margin, check.message);

    let result = gold.place_order(&order, None).await?;
    if !result.ok {
        println!("the broker declined: {}", result.message);
    }

    for position in gold.positions().await? {
        // `symbol` is what you sent; `broker_symbol` is what your broker calls it.
        println!("{} {} {} {}", position.ticket, position.symbol, position.broker_symbol, position.profit);
    }
    client.close().await;
    Ok(())
}
