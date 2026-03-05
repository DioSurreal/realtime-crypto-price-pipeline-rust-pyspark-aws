
use futures_util::StreamExt;
use tokio_tungstenite::connect_async;
use aws_sdk_s3::Client;
use chrono::Utc;
use tokio::time::{sleep, Duration};
use ingestor_rust::config::IngestorConfig;

#[tokio::main]
async fn main() {

    let cfg = IngestorConfig::build();

    let aws_cfg = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region(aws_sdk_s3::config::Region::new(cfg.region.clone()))
        .load()
        .await;
    
    let s3_client = Client::new(&aws_cfg);

    println!("Connecting to Binance WebSocket: {}...", cfg.ws_url);
    let (mut ws_stream, _) = connect_async(&cfg.ws_url).await.expect("Failed to connect");

    println!("Starting Ingestion to Bucket: {} (Every {} seconds)...", cfg.bucket_name, cfg.interval);

    while let Some(msg) = ws_stream.next().await {
        if let Ok(msg) = msg {
            if let Ok(text) = msg.to_text() {
                let now = Utc::now();
                let file_name = format!("{}/btc_price_{}.json", cfg.bronze_prefix, now.timestamp_millis());

                match s3_client
                    .put_object()
                    .bucket(&cfg.bucket_name)
                    .key(&file_name)
                    .body(text.as_bytes().to_vec().into())
                    .send()
                    .await 
                {
                    Ok(_) => println!("✅ Uploaded: {}", file_name),
                    Err(e) => println!("❌ S3 Error: {:?}", e),
                }

                sleep(Duration::from_secs(cfg.interval)).await;
            }
        }
    }
}


