//! Resumable download example
//!
//! Demonstrates downloading a file with automatic resume capability if the
//! process is interrupted or killed.
//!
//! The example uses SQLite persistence to save download progress every 5 seconds.
//! When restarted, it automatically restores downloads and resumes from where
//! they left off.
//!
//! Usage:
//!   1. Start the download:
//!      cargo run --example resumable_download --features http,storage -- <url>
//!
//!   2. While downloading, press Ctrl+C or kill the process to simulate interruption
//!
//!   3. Run the same command again - the download will resume from where it stopped
//!
//!   4. Once complete, the file will be in the downloads/ directory

use gosh_dl::{DownloadEngine, DownloadOptions, DownloadState, EngineConfig};
use std::env;
use std::path::PathBuf;
use std::time::Duration;
use tokio::time::sleep;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    let url = env::args()
        .nth(1)
        .filter(|s| !s.is_empty() && s != "-")
        .unwrap_or_else(|| "https://iso.omarchy.org/omarchy-3.4.2-2.iso".to_string());

    let download_dir = PathBuf::from("downloads");
    let db_path = PathBuf::from("downloads/resumable_download.db");

    tokio::fs::create_dir_all(&download_dir).await.ok();

    println!("========================================");
    println!("Resumable Download Example");
    println!("========================================");
    println!("URL: {url}");
    println!("Download directory: {}", download_dir.display());
    println!("Database: {}", db_path.display());
    println!();

    let config = EngineConfig {
        download_dir: download_dir.clone(),
        database_path: Some(db_path.clone()),
        max_concurrent_downloads: 3,
        max_connections_per_download: 8,
        ..Default::default()
    };

    let engine = DownloadEngine::new(config).await?;

    let restored_downloads = engine.stopped();
    let download_id = if !restored_downloads.is_empty() {
        let restored = &restored_downloads[0];
        println!("📦 Found restored download from previous session:");
        println!("   ID: {}", restored.id);
        println!("   Name: {}", restored.metadata.name);
        println!("   State: {:?}", restored.state);
        println!(
            "   Progress: {} / {} bytes",
            restored.progress.completed_size,
            restored
                .progress
                .total_size
                .map(|s| s.to_string())
                .unwrap_or_else(|| "unknown".to_string())
        );
        println!();

        println!("▶️  Resuming download...");
        engine.resume(restored.id).await?;
        restored.id
    } else {
        println!("🆕 Starting new download...");

        let options = DownloadOptions::default();
        let id = engine.add_http(&url, options).await?;
        println!("✅ Download added: {id}");
        id
    };

    println!();
    println!("📊 Monitoring download progress...");
    println!("   (Press Ctrl+C to interrupt and simulate crash)");
    println!();

    let mut events = engine.subscribe();

    let engine_clone = engine.clone();
    let download_id_clone = download_id;
    let progress_handle = tokio::spawn(async move {
        loop {
            sleep(Duration::from_secs(1)).await;

            if let Some(status) = engine_clone.status(download_id_clone) {
                let pct = status.progress.total_size.map_or_else(
                    || "??%".to_string(),
                    |total| {
                        if total == 0 {
                            "100%".to_string()
                        } else {
                            format!(
                                "{:.1}%",
                                status.progress.completed_size as f64 / total as f64 * 100.0
                            )
                        }
                    },
                );

                let speed = format_bytes(status.progress.download_speed);
                let eta = status
                    .progress
                    .eta_seconds
                    .map_or_else(|| "--".to_string(), |s| format!("{}s", s));

                print!(
                    "\r📥 {} | {:12} | {} | {}/s | ETA {} ",
                    &status.id.to_string()[..8],
                    format!("{:?}", status.state),
                    pct,
                    speed,
                    eta
                );
                let _ = std::io::Write::flush(&mut std::io::stdout());

                // Exit loop if download is complete or failed
                if matches!(
                    status.state,
                    DownloadState::Completed | DownloadState::Error { .. }
                ) {
                    println!();
                    break;
                }
            } else {
                break;
            }
        }
    });

    let event_handle = tokio::spawn(async move {
        loop {
            match tokio::time::timeout(Duration::from_secs(5), events.recv()).await {
                Ok(Ok(event)) => match &event {
                    gosh_dl::DownloadEvent::Completed { .. } => {
                        println!("✅ Download completed successfully!");
                        break;
                    }
                    gosh_dl::DownloadEvent::Failed {
                        error, retryable, ..
                    } => {
                        if *retryable {
                            println!("⚠️  Download failed (retryable): {}", error);
                        } else {
                            println!("❌ Download failed: {}", error);
                            break;
                        }
                    }
                    gosh_dl::DownloadEvent::Resumed { .. } => {
                        println!("🔄 Download resumed from saved state");
                    }
                    _ => {}
                },
                Ok(Err(_)) => break,
                Err(_) => continue,
            }
        }
    });

    tokio::select! {
        _ = progress_handle => {},
        _ = event_handle => {},
    }

    println!();
    println!("========================================");
    if let Some(status) = engine.status(download_id) {
        match status.state {
            DownloadState::Completed => {
                println!("✅ Download complete!");
                println!(
                    "📁 File saved to: {}",
                    download_dir
                        .join(status.metadata.filename.unwrap_or_default())
                        .display()
                );
            }
            DownloadState::Error { kind, message, .. } => {
                println!("❌ Download failed:");
                println!("   Kind: {}", kind);
                println!("   Message: {}", message);
            }
            _ => {
                println!("⏸️  Download state: {:?}", status.state);
                println!(
                    "   Progress: {} bytes downloaded",
                    status.progress.completed_size
                );
                println!();
                println!("💡 Run the same command again to resume!");
            }
        }
    }
    println!("========================================");

    engine.shutdown().await?;

    Ok(())
}

fn format_bytes(bytes: u64) -> String {
    if bytes >= 1_048_576 {
        format!("{:.1} MB", bytes as f64 / 1_048_576.0)
    } else if bytes >= 1024 {
        format!("{:.1} KB", bytes as f64 / 1024.0)
    } else {
        format!("{} B", bytes)
    }
}
