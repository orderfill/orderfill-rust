//! OrderFill: trade your own MetaTrader account from anywhere, by canonical symbol name.
//!
//! ```no_run
//! use orderfill::{Connect, OrderFill, PlaceOrder, Side};
//!
//! # async fn run() -> orderfill::Result<()> {
//! let client = OrderFill::new(std::env::var("ORDERFILL_API_KEY").unwrap());
//! let account = client.connect(Connect::new("12345", "password", "Exness-MT5Trial9")).await?;
//! account.place_order(&PlaceOrder::market("XAUUSD", Side::Buy, 0.1), None).await?;
//! let mut ticks = account.ticks("XAUUSD").await?;
//! while let Some(tick) = ticks.next().await {
//!     println!("{}", tick.bid);
//! }
//! client.close().await;
//! # Ok(()) }
//! ```
//!
//! That works on Exness (where the symbol is XAUUSDm), on Deriv, and on a broker
//! neither of us has heard of, because the translation happens server-side against
//! the symbol list your account actually has. You never write a suffix.

mod client;
mod connected;
mod error;
mod stream;
mod types;

pub use client::{AccountHandle, Brokers, ClosePosition, ClosePositions, Keys, ModifyOrder, ModifyPosition, OrderFill, TeamApi, TradeTransport, DEFAULT_BASE_URL};
pub use error::{Error, ErrorCode, Result};
pub use connected::{AccountState, ConnectedAccount, Feed, TickOptions};
pub use stream::{OrderFillStream, StreamOptions, Subscription, DEFAULT_STREAM_URL};
pub use types::*;
