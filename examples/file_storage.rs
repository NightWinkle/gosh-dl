//! File-based storage example
//!
//! Demonstrates using file-based metadata storage instead of SQLite.

use gosh_dl::{DownloadEngine, DownloadOptions, EngineConfig, DownloadState};
use std::path::PathBuf;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    let url = std::env::args()
        .nth(1)
        .filter(|s| !s.is_empty() && s != "-")
        .unwrap_or_else(|| "https://httpbin.org/bytes/10485760".to_string());

    let download_dir = PathBuf::from("downloads");
    let meta_dir = PathBuf::from("downloads/meta");

    tokio::fs::create_dir_all(&download_dir).await?;
    tokio::fs::create_dir_all(&meta_dir).await?;

    println!("========================================");
    println!("File-Based Storage Example");
    println!("========================================");
    println!("URL: {}", url);
    println!("Download directory: {}", download_dir.display());
    println!("Metadata directory: {}", meta_dir.display());
    println!();

    let config = EngineConfig {
        download_dir: download_dir.clone(),
        file_storage_dir: Some(meta_dir.clone()),
        max_concurrent_downloads: 3,
        max_connections_per_download: 8,
        ..Default::default()
    };

    let engine = DownloadEngine::new(config).await?;

    // Check for restored downloads
    let restored = engine.stopped();
    let download_id = if !restored.is_empty() {
        println!("Found {} restored download(s)", restored.len());
        let first = &restored[0];
        println!("Resuming: {}", first.id);
        engine.resume(first.id).await?;
        first.id
    } else {
        println!("Starting new download...");
        let id = engine.add_http(&url, DownloadOptions::default()).await?;
        println!("Download added: {}", id);
        id
    };

    // Monitor progress
    println!("Monitoring download progress...");
    loop {
        tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
        
        if let Some(status) = engine.status(download_id) {
            println!("Progress: {} / {} bytes", 
                status.progress.completed_size,
                status.progress.total_size.map(|s| s.to_string()).unwrap_or_else(|| "unknown".to_string())
            );
            
            if matches!(status.state, DownloadState::Completed) {
                println!("Download complete!");
                break;
            }
        }
    }

    engine.shutdown().await?;
    Ok(())
}
