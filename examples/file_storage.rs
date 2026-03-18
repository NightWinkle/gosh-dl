//! File-Based Storage Example
//!
//! Demonstrates using file-based metadata storage instead of SQLite.
//!
//! Usage: cargo run --example file_storage --features http,file-storage -- [OPTIONS] <URL>
//!
//! Options:
//!   --max-connections <N>  Number of concurrent connections (default: 4, use 1 for rate-limited servers)
//!   --help                 Show this help message

use gosh_dl::{DownloadEngine, DownloadOptions, DownloadState, EngineConfig};
use std::io::Write;
use std::path::PathBuf;

struct Args {
    url: String,
    max_connections: usize,
}

fn parse_args() -> Result<Args, String> {
    let args: Vec<String> = std::env::args().skip(1).collect();

    // Check for help
    if args.iter().any(|a| a == "--help" || a == "-h") {
        print_help();
        std::process::exit(0);
    }

    let mut url = None;
    let mut max_connections = 4usize;

    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];

        if arg == "--max-connections" {
            i += 1;
            if i >= args.len() {
                return Err("--max-connections requires a value".to_string());
            }
            max_connections = args[i]
                .parse()
                .map_err(|_| format!("Invalid number: {}", args[i]))?;
            if max_connections == 0 {
                return Err("max-connections must be at least 1".to_string());
            }
        } else if arg.starts_with("-") {
            return Err(format!("Unknown option: {}", arg));
        } else {
            // This is the URL
            if url.is_some() {
                return Err("Only one URL allowed".to_string());
            }
            url = Some(arg.clone());
        }
        i += 1;
    }

    let url = url.unwrap_or_else(|| "https://httpbin.org/bytes/10485760".to_string());

    Ok(Args {
        url,
        max_connections,
    })
}

fn print_help() {
    println!("File-Based Storage Example");
    println!();
    println!(
        "Usage: cargo run --example file_storage --features http,file-storage -- [OPTIONS] <URL>"
    );
    println!();
    println!("Arguments:");
    println!("  <URL>                  The URL to download (default: https://httpbin.org/bytes/10485760)");
    println!();
    println!("Options:");
    println!("  --max-connections <N>  Number of concurrent connections (default: 4)");
    println!("                         Use 1 for rate-limited servers");
    println!("  -h, --help             Show this help message");
    println!();
    println!("Examples:");
    println!("  # Download with default settings");
    println!("  cargo run --example file_storage --features http,file-storage");
    println!();
    println!("  # Download a specific file with single connection (for rate-limited servers)");
    println!("  cargo run --example file_storage --features http,file-storage -- \\");
    println!("      --max-connections 1 \\");
    println!("      https://example.com/file.tar");
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    let args = match parse_args() {
        Ok(a) => a,
        Err(e) => {
            eprintln!("Error: {}", e);
            eprintln!();
            print_help();
            std::process::exit(1);
        }
    };

    let download_dir = PathBuf::from("downloads");

    tokio::fs::create_dir_all(&download_dir).await?;

    println!("========================================");
    println!("File-Based Storage Example");
    println!("========================================");
    println!("URL: {}", args.url);
    println!(
        "Max connections: {} (use --max-connections 1 for rate-limited servers)",
        args.max_connections
    );
    println!("Download directory: {}", download_dir.display());
    println!("Metadata: stored alongside files as .goshm");
    println!();

    let config = EngineConfig {
        download_dir: download_dir.clone(),
        file_storage_dir: Some(download_dir.clone()), // Enable file storage
        max_concurrent_downloads: 3,
        max_connections_per_download: args.max_connections,
        ..Default::default()
    };

    let engine = DownloadEngine::new(config).await?;

    // Check for restored downloads (stopped, waiting, or active)
    let mut restored: Vec<_> = engine.stopped();
    restored.extend(engine.waiting());
    restored.extend(engine.active());

    // Find a download matching our exact URL or filename
    let url_clone = args.url.clone();
    let target_filename = url_clone.split('/').last().map(|s| s.to_string());

    // Cancel any restored downloads that don't match our target
    // (They might be stale .goshm files from previous runs)
    for status in &restored {
        let url_matches = status.metadata.url.as_ref() == Some(&url_clone);
        let filename_matches = status.metadata.filename.as_ref() == target_filename.as_ref();

        if !url_matches && !filename_matches {
            println!(
                "Ignoring unrelated restored download: {} ({})",
                status.id,
                status.metadata.filename.as_deref().unwrap_or("unknown")
            );
            // Cancel this download to clean it up
            let _ = engine.cancel(status.id, false).await;
        }
    }

    // Now find the matching download
    let matching = restored.iter().find(|s| {
        let url_matches = s.metadata.url.as_ref() == Some(&url_clone);
        let filename_matches = s.metadata.filename.as_ref() == target_filename.as_ref();
        url_matches || filename_matches
    });

    let download_id = if let Some(status) = matching {
        println!(
            "Found restored download: {} (state: {:?})",
            status.id, status.state
        );

        // Start/resume based on state
        match status.state {
            DownloadState::Paused => {
                println!("Resuming paused download...");
                engine.resume(status.id).await?;
            }
            DownloadState::Queued => {
                println!("Starting queued download...");
                engine.start(status.id).await?;
            }
            DownloadState::Completed => {
                println!("Download already completed!");
                // The .goshm file should have been deleted, but if it wasn't,
                // we'll just start a new download
                println!("Starting fresh download...");
                let id = engine
                    .add_http(&args.url, DownloadOptions::default())
                    .await?;
                println!("Download added: {}", id);
                return Ok(());
            }
            _ => {
                println!("Download already active, monitoring...");
            }
        }
        status.id
    } else {
        println!("Starting new download...");
        let id = engine
            .add_http(&args.url, DownloadOptions::default())
            .await?;
        println!("Download added: {}", id);
        id
    };

    // Monitor progress with single-line output
    println!();
    let mut last_completed = 0u64;
    let start_time = std::time::Instant::now();
    let mut last_update = start_time;

    loop {
        tokio::select! {
            _ = tokio::time::sleep(tokio::time::Duration::from_millis(500)) => {}
            _ = tokio::signal::ctrl_c() => {
                println!("\nInterrupt received, shutting down and saving progress...");
                engine.shutdown().await?;
                return Ok(());
            }
        }

        if let Some(status) = engine.status(download_id) {
            let now = std::time::Instant::now();
            let elapsed = now.duration_since(last_update).as_secs_f64();

            // Calculate speed (bytes per second)
            let speed = if elapsed > 0.0 {
                let bytes_diff = status
                    .progress
                    .completed_size
                    .saturating_sub(last_completed);
                bytes_diff as f64 / elapsed
            } else {
                0.0
            };

            // Format progress
            let completed = format_bytes(status.progress.completed_size);
            let total = status
                .progress
                .total_size
                .map(|s| format_bytes(s))
                .unwrap_or_else(|| "?".to_string());
            let speed_str = format_bytes(speed as u64);

            // Calculate percentage
            let percent = status
                .progress
                .total_size
                .map(|t| {
                    if t > 0 {
                        (status.progress.completed_size * 100) / t
                    } else {
                        0
                    }
                })
                .unwrap_or(0);

            // Print progress on same line
            print!(
                "\r[{:>3}%] {} / {} @ {}/s - {:?}",
                percent, completed, total, speed_str, status.state
            );
            std::io::stdout().flush()?;

            last_completed = status.progress.completed_size;
            last_update = now;

            if matches!(status.state, DownloadState::Completed) {
                println!("\nDownload complete!");
                let total_time = start_time.elapsed();
                println!("Total time: {:.2}s", total_time.as_secs_f64());
                println!(
                    "Average speed: {}/s",
                    format_bytes(
                        (status.progress.completed_size as f64 / total_time.as_secs_f64()) as u64
                    )
                );
                break;
            }

            if matches!(status.state, DownloadState::Error { .. }) {
                println!("\nDownload failed!");
                break;
            }
        }
    }

    engine.shutdown().await?;
    Ok(())
}

/// Format bytes into human-readable string
fn format_bytes(bytes: u64) -> String {
    const UNITS: &[&str] = &["B", "KB", "MB", "GB", "TB"];
    let mut size = bytes as f64;
    let mut unit_idx = 0;

    while size >= 1024.0 && unit_idx < UNITS.len() - 1 {
        size /= 1024.0;
        unit_idx += 1;
    }

    if unit_idx == 0 {
        format!("{} {}", bytes, UNITS[unit_idx])
    } else {
        format!("{:.2} {}", size, UNITS[unit_idx])
    }
}
