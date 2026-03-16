//! File-based storage backend using postcard serialization

use std::path::{PathBuf};
use async_trait::async_trait;

use crate::error::{EngineError, Result, StorageErrorKind};
use crate::storage::{Storage, Segment, SegmentState};
use crate::storage::meta::{DownloadMeta, DownloadStateMeta, SegmentMeta, SegmentStateMeta, migrate_meta};
use crate::types::{DownloadState, DownloadId, DownloadProgress, DownloadMetadata, DownloadPriority, DownloadKind, ExpectedChecksum, ChecksumAlgorithm, DownloadStatus};
use chrono::{DateTime, Utc};

/// File-based storage backend
/// 
/// Stores download metadata in `.part.meta` files alongside the `.part` download files.
pub struct FileStorage {
    /// Base directory for downloads
    download_dir: PathBuf,
}

impl FileStorage {
    /// Create new FileStorage instance
    pub fn new(download_dir: PathBuf) -> Self {
        Self { download_dir }
    }

    /// Get metadata file path for a download
    fn meta_path(&self, id: DownloadId) -> PathBuf {
        self.download_dir.join(format!("{}.part.meta", id))
    }

    /// Serialize metadata to bytes using postcard
    fn serialize_meta(&self, meta: &DownloadMeta) -> Result<Vec<u8>> {
        postcard::to_allocvec(meta)
            .map_err(|e| EngineError::storage(
                StorageErrorKind::Io,
                "meta",
                format!("Failed to serialize: {}", e),
            ))
    }

    /// Deserialize metadata from bytes with migration support
    fn deserialize_meta(&self, bytes: &[u8]) -> Result<DownloadMeta> {
        migrate_meta(bytes)
            .map_err(|e| EngineError::storage(
                StorageErrorKind::Io,
                "meta",
                format!("Failed to deserialize: {}", e),
            ))
    }

    /// Convert DownloadStatus to DownloadMeta
    fn status_to_meta(&self, status: &DownloadStatus, segments: &[Segment]) -> Result<DownloadMeta> {
        let state = match &status.state {
            DownloadState::Queued => DownloadStateMeta::Queued,
            DownloadState::Connecting => DownloadStateMeta::Connecting,
            DownloadState::Downloading => DownloadStateMeta::Downloading,
            DownloadState::Paused => DownloadStateMeta::Paused,
            DownloadState::Completed => DownloadStateMeta::Completed,
            DownloadState::Error { kind, message, .. } => DownloadStateMeta::Error {
                kind: kind.clone(),
                message: message.clone(),
            },
            // Seeding state is converted to Downloading for file storage
            DownloadState::Seeding => DownloadStateMeta::Downloading,
        };

        let segment_metas = segments.iter().map(|seg| {
            let seg_state = match &seg.state {
                SegmentState::Pending => SegmentStateMeta::Pending,
                SegmentState::Downloading => SegmentStateMeta::Downloading,
                SegmentState::Completed => SegmentStateMeta::Completed,
                // Failed segments are stored as Pending to allow retry
                SegmentState::Failed { .. } => SegmentStateMeta::Pending,
            };

            SegmentMeta {
                index: seg.index,
                start: seg.start,
                end: seg.end,
                downloaded: seg.downloaded,
                state: seg_state,
            }
        }).collect();

        let (checksum_algo, checksum_expected) = match &status.metadata.checksum {
            Some(checksum) => {
                let algo = match checksum.algorithm {
                    ChecksumAlgorithm::Md5 => "Md5",
                    ChecksumAlgorithm::Sha256 => "Sha256",
                };
                (Some(algo.to_string()), Some(checksum.value.clone()))
            },
            None => (None, None),
        };

        Ok(DownloadMeta {
            version: crate::storage::meta::CURRENT_VERSION,
            id: status.id.to_string(),
            url: status.metadata.url.clone().unwrap_or_default(),
            filename: status.metadata.filename.clone().unwrap_or_else(|| status.metadata.name.clone()),
            save_dir: status.metadata.save_dir.to_string_lossy().to_string(),
            total_size: status.progress.total_size,
            completed_size: status.progress.completed_size,
            state,
            segments: segment_metas,
            created_at: status.created_at.to_rfc3339(),
            updated_at: Utc::now().to_rfc3339(),
            user_agent: status.metadata.user_agent.clone(),
            referer: status.metadata.referer.clone(),
            etag: status.metadata.etag.clone(),
            last_modified: status.metadata.last_modified.clone(),
            priority: status.priority as u8,
            checksum_algo,
            checksum_expected,
        })
    }

    /// Convert DownloadMeta to DownloadStatus and segments
    fn meta_to_status(&self, meta: &DownloadMeta) -> Result<(DownloadStatus, Vec<Segment>)> {
        let id = DownloadId::from_gid(&meta.id)
            .ok_or_else(|| EngineError::storage(
                StorageErrorKind::Io,
                "meta",
                format!("Invalid download ID: {}", meta.id),
            ))?;

        let state = match &meta.state {
            DownloadStateMeta::Queued => DownloadState::Queued,
            DownloadStateMeta::Connecting => DownloadState::Connecting,
            DownloadStateMeta::Downloading => DownloadState::Downloading,
            DownloadStateMeta::Paused => DownloadState::Paused,
            DownloadStateMeta::Completed => DownloadState::Completed,
            DownloadStateMeta::Error { kind, message } => DownloadState::Error {
                kind: kind.clone(),
                message: message.clone(),
                retryable: true, // Default to retryable on restore
            },
        };

        let segments: Vec<Segment> = meta.segments.iter().map(|seg| {
            let seg_state = match seg.state {
                SegmentStateMeta::Pending => SegmentState::Pending,
                SegmentStateMeta::Downloading => SegmentState::Downloading,
                SegmentStateMeta::Completed => SegmentState::Completed,
            };

            Segment {
                index: seg.index,
                start: seg.start,
                end: seg.end,
                downloaded: seg.downloaded,
                state: seg_state,
            }
        }).collect();

        let priority = match meta.priority {
            0 => DownloadPriority::Normal,
            1 => DownloadPriority::High,
            2 => DownloadPriority::Critical,
            _ => DownloadPriority::Low,
        };

        let checksum = match (&meta.checksum_algo, &meta.checksum_expected) {
            (Some(algo), Some(value)) => {
                let algorithm = match algo.as_str() {
                    "Md5" => ChecksumAlgorithm::Md5,
                    "Sha256" => ChecksumAlgorithm::Sha256,
                    _ => return Err(EngineError::storage(
                        StorageErrorKind::Io,
                        "meta",
                        format!("Unknown checksum algorithm: {}", algo),
                    )),
                };
                Some(ExpectedChecksum {
                    algorithm,
                    value: value.clone(),
                })
            },
            _ => None,
        };

        let created_at = DateTime::parse_from_rfc3339(&meta.created_at)
            .map_err(|e| EngineError::storage(
                StorageErrorKind::Io,
                "meta",
                format!("Invalid created_at timestamp: {}", e),
            ))?
            .with_timezone(&Utc);

        let completed_at = if matches!(state, DownloadState::Completed) {
            Some(Utc::now())
        } else {
            None
        };

        let status = DownloadStatus {
            id,
            kind: DownloadKind::Http, // Default to HTTP for file storage
            state,
            priority,
            progress: DownloadProgress {
                total_size: meta.total_size,
                completed_size: meta.completed_size,
                download_speed: 0,
                upload_speed: 0,
                connections: segments.len() as u32,
                seeders: 0,
                peers: 0,
                eta_seconds: None,
            },
            metadata: DownloadMetadata {
                name: meta.filename.clone(),
                url: Some(meta.url.clone()),
                magnet_uri: None,
                info_hash: None,
                save_dir: PathBuf::from(&meta.save_dir),
                filename: Some(meta.filename.clone()),
                user_agent: meta.user_agent.clone(),
                referer: meta.referer.clone(),
                headers: vec![],
                cookies: vec![],
                checksum,
                mirrors: vec![],
                etag: meta.etag.clone(),
                last_modified: meta.last_modified.clone(),
            },
            torrent_info: None,
            peers: None,
            created_at,
            completed_at,
        };

        Ok((status, segments))
    }
}

#[async_trait]
impl Storage for FileStorage {
    async fn save_download(&self, status: &DownloadStatus) -> Result<()> {
        // Load existing segments or use empty vec
        let segments = self.load_segments(status.id).await?;
        
        let mut meta = self.status_to_meta(status, &segments)?;
        meta.touch();
        let bytes = self.serialize_meta(&meta)?;
        let path = self.meta_path(status.id);
        
        // Atomic write: write to temp file, then rename
        let temp_path = path.with_extension("tmp");
        
        tokio::fs::write(&temp_path, &bytes).await
            .map_err(|e| EngineError::storage(
                StorageErrorKind::Io,
                temp_path.clone(),
                format!("Failed to write temp file: {}", e),
            ))?;
        
        tokio::fs::rename(&temp_path, &path).await
            .map_err(|e| EngineError::storage(
                StorageErrorKind::Io,
                path.clone(),
                format!("Failed to rename temp file: {}", e),
            ))?;
        
        Ok(())
    }

    async fn load_download(&self, id: DownloadId) -> Result<Option<DownloadStatus>> {
        let path = self.meta_path(id);
        
        if !path.exists() {
            return Ok(None);
        }
        
        let bytes = tokio::fs::read(&path).await
            .map_err(|e| EngineError::storage(
                StorageErrorKind::Io,
                path.clone(),
                format!("Failed to read meta file: {}", e),
            ))?;
        
        if bytes.is_empty() {
            return Ok(None);
        }
        
        let meta = self.deserialize_meta(&bytes)?;
        let (status, _segments) = self.meta_to_status(&meta)?;
        
        Ok(Some(status))
    }

    async fn load_all(&self) -> Result<Vec<DownloadStatus>> {
        let mut entries = match tokio::fs::read_dir(&self.download_dir).await {
            Ok(e) => e,
            Err(_) => return Ok(Vec::new()),
        };
        
        let mut downloads = Vec::new();
        
        while let Ok(Some(entry)) = entries.next_entry().await {
            let path = entry.path();
            let ext = path.extension().and_then(|e| e.to_str());
            
            if ext == Some("meta") {
                if let Ok(bytes) = tokio::fs::read(&path).await {
                    if !bytes.is_empty() {
                        if let Ok(meta) = self.deserialize_meta(&bytes) {
                            if let Ok((status, _segments)) = self.meta_to_status(&meta) {
                                downloads.push(status);
                            }
                        }
                    }
                }
            }
        }
        
        Ok(downloads)
    }

    async fn delete_download(&self, id: DownloadId) -> Result<()> {
        let path = self.meta_path(id);
        if path.exists() {
            tokio::fs::remove_file(&path).await
                .map_err(|e| EngineError::storage(
                    StorageErrorKind::Io,
                    path.clone(),
                    format!("Failed to delete meta file: {}", e),
                ))?;
        }
        Ok(())
    }

    async fn save_segments(&self, id: DownloadId, segments: &[Segment]) -> Result<()> {
        let status = self.load_download(id).await?
            .ok_or_else(|| EngineError::NotFound(id.to_string()))?;
        
        let mut meta = self.status_to_meta(&status, segments)?;
        meta.touch();
        let bytes = self.serialize_meta(&meta)?;
        let path = self.meta_path(id);
        
        // Atomic write: write to temp file, then rename
        let temp_path = path.with_extension("tmp");
        
        tokio::fs::write(&temp_path, &bytes).await
            .map_err(|e| EngineError::storage(
                StorageErrorKind::Io,
                temp_path.clone(),
                format!("Failed to write temp file: {}", e),
            ))?;
        
        tokio::fs::rename(&temp_path, &path).await
            .map_err(|e| EngineError::storage(
                StorageErrorKind::Io,
                path.clone(),
                format!("Failed to rename temp file: {}", e),
            ))?;
        
        Ok(())
    }

    async fn load_segments(&self, id: DownloadId) -> Result<Vec<Segment>> {
        let path = self.meta_path(id);
        
        if !path.exists() {
            return Ok(Vec::new());
        }
        
        let bytes = tokio::fs::read(&path).await
            .map_err(|e| EngineError::storage(
                StorageErrorKind::Io,
                path.clone(),
                format!("Failed to read meta file: {}", e),
            ))?;
        
        if bytes.is_empty() {
            return Ok(Vec::new());
        }
        
        let meta = self.deserialize_meta(&bytes)?;
        let (_status, segments) = self.meta_to_status(&meta)?;
        
        Ok(segments)
    }

    async fn delete_segments(&self, id: DownloadId) -> Result<()> {
        // Segments are stored in the same file, so we update with empty segments
        if let Some(_status) = self.load_download(id).await? {
            let empty_segments: Vec<Segment> = vec![];
            self.save_segments(id, &empty_segments).await?;
        }
        Ok(())
    }

    async fn save_torrent_data(&self, _id: DownloadId, _data: &[u8]) -> Result<()> {
        // Not implemented for file storage
        Ok(())
    }

    async fn load_torrent_data(&self, _id: DownloadId) -> Result<Option<Vec<u8>>> {
        // Not implemented for file storage
        Ok(None)
    }

    async fn health_check(&self) -> Result<()> {
        // Check if directory is writable
        tokio::fs::create_dir_all(&self.download_dir).await
            .map_err(|e| EngineError::storage(
                StorageErrorKind::Io,
                self.download_dir.clone(),
                format!("Health check failed: {}", e),
            ))
    }

    async fn compact(&self) -> Result<()> {
        // No-op for file storage
        Ok(())
    }
}
