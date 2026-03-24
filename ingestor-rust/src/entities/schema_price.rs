
use serde::{Deserialize, Serialize};

#[derive(Serialize, Debug)]
pub struct StandardPrice {
    pub symbol: String,
    pub price: f64,
    pub exchange: String,
    pub event_time: u64,
    pub ingest_time: u64,
}

#[derive(Deserialize)]
pub struct BinanceRaw {
    pub s: String,
    pub p: String,
    #[serde(rename = "T")]
    pub t: u64,
}

#[derive(Deserialize)]
pub struct KuCoinRaw {
    pub data: KuCoinData,
}

#[derive(Deserialize)]
pub struct KuCoinData {
    pub symbol: String,
    #[serde(rename = "lastTradedPrice")]
    pub last_traded_price: String,
    pub time: u64,
}
