use futures_util::StreamExt;
use ingestor_rust::entities::schema_price::{BinanceRaw, StandardPrice};
use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::sleep;
use tokio_tungstenite::{connect_async, tungstenite::protocol::Message};

const PUBLISH_INTERVAL_MS: u64 = 3_000;

#[tokio::main]
async fn main() {
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", "localhost:9092")
        .create()
        .expect("Producer creation error");

    let btc_url = "wss://stream.binance.com:9443/ws/btcusdt@aggTrade";
    let eth_url = "wss://stream.binance.com:9443/ws/ethusdt@aggTrade";

    let btc_task = tokio::spawn(handle_binance_stream("btcusdt", btc_url, producer.clone()));
    let eth_task = tokio::spawn(handle_binance_stream("ethusdt", eth_url, producer.clone()));

    let _ = tokio::join!(btc_task, eth_task);
}

async fn handle_binance_stream(pair: &str, url: &str, producer: FutureProducer) {
    let mut last_published_at_ms: u64 = 0;

    loop {
        match connect_async(url).await {
            Ok((mut ws_stream, _)) => {
                println!("Connected to binance {}", pair);

                while let Some(msg_result) = ws_stream.next().await {
                    let msg = match msg_result {
                        Ok(m) => m,
                        Err(e) => {
                            eprintln!("binance {pair} stream error: {e}");
                            break;
                        }
                    };

                    if let Message::Text(text) = msg {
                        let now = SystemTime::now()
                            .duration_since(UNIX_EPOCH)
                            .unwrap()
                            .as_millis() as u64;

                        let normalized_data = serde_json::from_str::<BinanceRaw>(&text)
                            .ok()
                            .map(|b| StandardPrice {
                                symbol: b.s,
                                price: b.p.parse().unwrap_or(0.0),
                                exchange: "binance".to_string(),
                                event_time: b.t,
                                ingest_time: now,
                            });

                        if let Some(data) = normalized_data {
                            if now.saturating_sub(last_published_at_ms) < PUBLISH_INTERVAL_MS {
                                continue;
                            }

                            let payload = serde_json::to_string(&data).unwrap();
                            let record = FutureRecord::to("crypto-raw")
                                .payload(&payload)
                                .key(&data.symbol);

                            let _ = producer.send(record, Duration::from_secs(0)).await;
                            last_published_at_ms = now;
                        }
                    }
                }

                eprintln!("binance {pair} disconnected. Reconnecting in 3s...");
            }
            Err(e) => {
                eprintln!("Failed to connect to binance {pair}: {e}. Retrying in 3s...");
            }
        }

        sleep(Duration::from_secs(3)).await;
    }
}
