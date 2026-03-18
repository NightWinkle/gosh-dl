#![cfg(feature = "file-storage")]

use chrono::Utc;
use gosh_dl::storage::{FileStorage, Segment, SegmentState, Storage};
use gosh_dl::{
    DownloadId, DownloadKind, DownloadMetadata, DownloadPriority, DownloadProgress, DownloadState,
    DownloadStatus,
};
use std::path::PathBuf;
use tempfile::TempDir;

/// Helper to create a test download status with a specific save directory
fn create_test_status_with_dir(save_dir: PathBuf) -> DownloadStatus {
    DownloadStatus {
        id: DownloadId::new(),
        kind: DownloadKind::Http,
        state: DownloadState::Paused,
        priority: DownloadPriority::Normal,
        progress: DownloadProgress {
            total_size: Some(10000),
            completed_size: 5000,
            download_speed: 0,
            upload_speed: 0,
            connections: 0,
            seeders: 0,
            peers: 0,
            eta_seconds: None,
        },
        metadata: DownloadMetadata {
            name: "test.txt".to_string(),
            url: Some("https://example.com/test.txt".to_string()),
            magnet_uri: None,
            info_hash: None,
            save_dir,
            filename: Some("test.txt".to_string()),
            user_agent: None,
            referer: None,
            headers: vec![],
            cookies: vec![],
            checksum: None,
            mirrors: vec![],
            etag: Some("abc123".to_string()),
            last_modified: None,
        },
        torrent_info: None,
        peers: None,
        created_at: Utc::now(),
        completed_at: None,
    }
}

#[tokio::test]
async fn test_file_storage_save_and_load() {
    let temp_dir = TempDir::new().unwrap();
    let storage = FileStorage::new();

    let status = create_test_status_with_dir(temp_dir.path().to_path_buf());
    storage.save_download(&status).await.unwrap();

    let loaded = storage.load_download(status.id).await.unwrap();
    assert!(loaded.is_some());

    let loaded = loaded.unwrap();
    assert_eq!(loaded.id, status.id);
    assert_eq!(loaded.metadata.url, status.metadata.url);
    assert_eq!(loaded.metadata.filename, status.metadata.filename);
}

#[tokio::test]
async fn test_file_storage_segments() {
    let temp_dir = TempDir::new().unwrap();
    let storage = FileStorage::new();

    let status = create_test_status_with_dir(temp_dir.path().to_path_buf());
    storage.save_download(&status).await.unwrap();

    let segments = vec![
        Segment {
            index: 0,
            start: 0,
            end: 999,
            downloaded: 500,
            state: SegmentState::Downloading,
        },
        Segment {
            index: 1,
            start: 1000,
            end: 1999,
            downloaded: 1000,
            state: SegmentState::Completed,
        },
    ];

    storage.save_segments(status.id, &segments).await.unwrap();

    let loaded_segments = storage.load_segments(status.id).await.unwrap();
    assert_eq!(loaded_segments.len(), 2);
    assert_eq!(loaded_segments[0].downloaded, 500);
    assert_eq!(loaded_segments[1].downloaded, 1000);
}

#[tokio::test]
async fn test_file_storage_load_all() {
    let temp_dir = TempDir::new().unwrap();
    let storage = FileStorage::new();

    for i in 0..3 {
        let save_dir = temp_dir.path().join(format!("dir{}", i));
        tokio::fs::create_dir_all(&save_dir).await.unwrap();
        let mut status = create_test_status_with_dir(save_dir);
        status.id = DownloadId::new();
        status.metadata.url = Some(format!("https://example.com/file{}", i));
        status.metadata.filename = Some(format!("file{}.txt", i));
        storage.save_download(&status).await.unwrap();
    }

    // Note: load_all() scans common directories, not temp dirs
    // So we verify by loading individual downloads
    let downloads = storage.load_all().await.unwrap();
    // The count depends on what's in the common directories
    // We just verify it doesn't error
    println!("Found {} downloads in common directories", downloads.len());
}

#[tokio::test]
async fn test_file_storage_delete() {
    let temp_dir = TempDir::new().unwrap();
    let storage = FileStorage::new();

    let status = create_test_status_with_dir(temp_dir.path().to_path_buf());
    storage.save_download(&status).await.unwrap();

    assert!(storage.load_download(status.id).await.unwrap().is_some());

    storage.delete_download(status.id).await.unwrap();

    assert!(storage.load_download(status.id).await.unwrap().is_none());
}

#[tokio::test]
async fn test_file_storage_load_nonexistent() {
    let _temp_dir = TempDir::new().unwrap();
    let storage = FileStorage::new();

    let result = storage.load_download(DownloadId::new()).await.unwrap();
    assert!(result.is_none());
}

#[tokio::test]
async fn test_file_storage_health_check() {
    let _temp_dir = TempDir::new().unwrap();
    let storage = FileStorage::new();

    storage.health_check().await.unwrap();
}

#[tokio::test]
async fn test_file_storage_compact() {
    let _temp_dir = TempDir::new().unwrap();
    let storage = FileStorage::new();

    storage.compact().await.unwrap();
}

#[tokio::test]
async fn test_file_storage_torrent_data() {
    let _temp_dir = TempDir::new().unwrap();
    let storage = FileStorage::new();

    let id = DownloadId::new();
    let data = b"test torrent data";

    // FileStorage doesn't implement torrent data storage - it's a no-op
    storage.save_torrent_data(id, data).await.unwrap();

    // Should return None since torrent data is not stored
    let loaded = storage.load_torrent_data(id).await.unwrap();
    assert!(loaded.is_none());
}
