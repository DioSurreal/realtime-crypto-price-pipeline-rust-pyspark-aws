use std::env;
use dotenvy::dotenv;

pub struct IngestorConfig {
    pub ws_url: String,
    pub bucket_name: String,
    pub region: String,
    pub interval: u64,
    pub bronze_prefix: String,
}

impl IngestorConfig {
    pub fn build() -> Self {
        dotenv().ok();
        Self {
            ws_url: format!(
                "{}/{}@trade",
                env::var("BINANCE_WS_URL")
                    .unwrap_or_else(|_| "wss://stream.binance.com:9443/ws".to_string()),
                env::var("CRYPTO_SYMBOL").unwrap_or_else(|_| "btcusdt".to_string())
            ),
            bucket_name: env::var("AWS_S3_BUCKET").expect("AWS_S3_BUCKET missing"),
            region: env::var("AWS_REGION").unwrap_or_else(|_| "ap-southeast-1".to_string()),
            interval: env::var("INGEST_INTERVAL_SEC")
                .unwrap_or_else(|_| "3".to_string())
                .parse()
                .unwrap_or(3),
            bronze_prefix: env::var("S3_BRONZE_PREFIX").unwrap_or_else(|_| "bronze".to_string()),
        }
    }
}
