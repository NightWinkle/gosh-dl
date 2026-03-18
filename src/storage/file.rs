//! File-based storage backend using postcard serialization

use async_trait::async_trait;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use crate::error::{EngineError, Result, StorageErrorKind};
use crate::storage::meta::{
    migrate_meta, DownloadMeta, DownloadStateMeta, SegmentMeta, SegmentStateMeta,
};
use crate::storage::{Segment, SegmentState, Storage};
use crate::types::{
    ChecksumAlgorithm, DownloadId, DownloadKind, DownloadMetadata, DownloadPriority,
    DownloadProgress, DownloadState, DownloadStatus, ExpectedChecksum,
};
use chrono::{DateTime, Utc};

/// Thread-safe set of known directories
#[derive(Default)]
pub struct FileStorage {
    /// Directories we've saved metadata to (for load_all scanning)
    known_dirs: Mutex<Vec<PathBuf>>,
}

/// Get the metadata file path for a target file
/// The .goshm file is stored alongside the target file with .goshm extension
fn goshm_path_for(target_path: &Path) -> PathBuf {
    // Get the filename and replace/add .goshm extension
    if let Some(stem) = target_path.file_stem() {
        // File has an extension (e.g., file.tar -> file.goshm)
        // or no extension (e.g., filename -> filename.goshm)
        let mut new_name = stem.to_os_string();
        new_name.push(".goshm");
        target_path.with_file_name(new_name)
    } else {
        // Fallback: just append .goshm
        target_path.with_extension("goshm")
    }
}

/// Get metadata path from download status
fn meta_path_from_status(status: &DownloadStatus) -> PathBuf {
    let filename = status
        .metadata
        .filename
        .as_deref()
        .or_else(|| {
            status
                .metadata
                .url
                .as_ref()
                .and_then(|url| url.split('/').last().filter(|s| !s.is_empty()))
        })
        .unwrap_or(&status.metadata.name);

    let save_dir = &status.metadata.save_dir;
    let target_path = save_dir.join(filename);

    goshm_path_for(&target_path)
}

/// Scan directories for .goshm files (non-recursive for simplicity)
async fn scan_for_goshm_files(dirs: &[PathBuf]) -> Vec<PathBuf> {
    let mut files = Vec::new();

    for dir in dirs {
        let mut entries = match tokio::fs::read_dir(dir).await {
            Ok(e) => e,
            Err(_) => continue,
        };

        while let Ok(Some(entry)) = entries.next_entry().await {
            let path = entry.path();
            if path.is_file() && path.extension().and_then(|e| e.to_str()) == Some("goshm") {
                files.push(path);
            }
        }
    }

    files
}

impl FileStorage {
    /// Create new FileStorage instance
    pub fn new() -> Self {
        Self {
            known_dirs: Mutex::new(vec![PathBuf::from("."), PathBuf::from("downloads")]),
        }
    }

    /// Add a directory to the known directories list
    fn add_known_dir(&self, path: &Path) {
        if let Some(parent) = path.parent() {
            let mut dirs = self.known_dirs.lock().unwrap();
            let path_buf = parent.to_path_buf();
            if !dirs.contains(&path_buf) {
                dirs.push(path_buf);
            }
        }
    }

    /// Get all known directories
    fn get_known_dirs(&self) -> Vec<PathBuf> {
        let mut dirs = self.known_dirs.lock().unwrap().clone();

        // Also add user's download directory
        if let Some(user_dl) = dirs::download_dir() {
            if !dirs.contains(&user_dl) {
                dirs.push(user_dl);
            }
        }

        dirs
    }

    /// Serialize metadata to bytes using postcard
    fn serialize_meta(&self, meta: &DownloadMeta) -> Result<Vec<u8>> {
        postcard::to_allocvec(meta).map_err(|e| {
            EngineError::storage(
                StorageErrorKind::Io,
                "meta",
                format!("Failed to serialize: {}", e),
            )
        })
    }

    /// Deserialize metadata from bytes with migration support
    fn deserialize_meta(&self, bytes: &[u8]) -> Result<DownloadMeta> {
        migrate_meta(bytes).map_err(|e| {
            EngineError::storage(
                StorageErrorKind::Io,
                "meta",
                format!("Failed to deserialize: {}", e),
            )
        })
    }

    /// Convert DownloadStatus to DownloadMeta
    fn status_to_meta(
        &self,
        status: &DownloadStatus,
        segments: &[Segment],
    ) -> Result<DownloadMeta> {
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

        let segment_metas = segments
            .iter()
            .map(|seg| {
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
            })
            .collect();

        let (checksum_algo, checksum_expected) = match &status.metadata.checksum {
            Some(checksum) => {
                let algo = match checksum.algorithm {
                    ChecksumAlgorithm::Md5 => "Md5",
                    ChecksumAlgorithm::Sha256 => "Sha256",
                };
                (Some(algo.to_string()), Some(checksum.value.clone()))
            }
            None => (None, None),
        };

        Ok(DownloadMeta {
            version: crate::storage::meta::CURRENT_VERSION,
            id: hex::encode(status.id.as_uuid().as_bytes()),
            url: status.metadata.url.clone().unwrap_or_default(),
            filename: status
                .metadata
                .filename
                .clone()
                .unwrap_or_else(|| status.metadata.name.clone()),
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
        // Parse the full 32-char hex UUID
        let id = if meta.id.len() == 32 {
            let bytes = hex::decode(&meta.id).map_err(|e| {
                EngineError::storage(
                    StorageErrorKind::Io,
                    "meta",
                    format!("Invalid download ID hex: {}", e),
                )
            })?;
            let uuid_bytes: [u8; 16] = bytes.try_into().map_err(|_| {
                EngineError::storage(
                    StorageErrorKind::Io,
                    "meta",
                    "Invalid download ID length".to_string(),
                )
            })?;
            DownloadId::from_uuid(uuid::Uuid::from_bytes(uuid_bytes))
        } else {
            // Fallback: try legacy GID format (16 chars = 8 bytes)
            DownloadId::from_gid(&meta.id).ok_or_else(|| {
                EngineError::storage(
                    StorageErrorKind::Io,
                    "meta",
                    format!("Invalid download ID: {}", meta.id),
                )
            })?
        };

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

        let segments: Vec<Segment> = meta
            .segments
            .iter()
            .map(|seg| {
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
            })
            .collect();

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
                    _ => {
                        return Err(EngineError::storage(
                            StorageErrorKind::Io,
                            "meta",
                            format!("Unknown checksum algorithm: {}", algo),
                        ))
                    }
                };
                Some(ExpectedChecksum {
                    algorithm,
                    value: value.clone(),
                })
            }
            _ => None,
        };

        let created_at = DateTime::parse_from_rfc3339(&meta.created_at)
            .map_err(|e| {
                EngineError::storage(
                    StorageErrorKind::Io,
                    "meta",
                    format!("Invalid created_at timestamp: {}", e),
                )
            })?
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
        let path = meta_path_from_status(status);

        // Track this directory for future scans
        self.add_known_dir(&path);

        // Ensure parent directory exists
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await.map_err(|e| {
                EngineError::storage(
                    StorageErrorKind::Io,
                    parent.to_path_buf(),
                    format!("Failed to create directory: {}", e),
                )
            })?;
        }

        // Load existing segments or use empty vec
        let segments = self.load_segments(status.id).await?;

        let mut meta = self.status_to_meta(status, &segments)?;
        meta.touch();
        let bytes = self.serialize_meta(&meta)?;

        // Atomic write: write to temp file (in same directory), then rename
        let temp_path = path.with_extension("goshm.tmp");

        tokio::fs::write(&temp_path, &bytes).await.map_err(|e| {
            EngineError::storage(
                StorageErrorKind::Io,
                temp_path.clone(),
                format!("Failed to write temp file: {}", e),
            )
        })?;

        tokio::fs::rename(&temp_path, &path).await.map_err(|e| {
            EngineError::storage(
                StorageErrorKind::Io,
                path.clone(),
                format!("Failed to rename temp file: {}", e),
            )
        })?;

        Ok(())
    }

    async fn load_download(&self, id: DownloadId) -> Result<Option<DownloadStatus>> {
        // First try to find by scanning known directories
        let all = self.load_all().await?;

        if let Some(status) = all.into_iter().find(|s| s.id == id) {
            return Ok(Some(status));
        }

        // If not found, try legacy path format (ID-based) for backward compatibility
        let legacy_path = PathBuf::from(format!("{}.goshm", id));
        if legacy_path.exists() {
            if let Ok(bytes) = tokio::fs::read(&legacy_path).await {
                if !bytes.is_empty() {
                    if let Ok(meta) = self.deserialize_meta(&bytes) {
                        if let Ok((status, _segments)) = self.meta_to_status(&meta) {
                            return Ok(Some(status));
                        }
                    }
                }
            }
        }

        Ok(None)
    }

    async fn load_all(&self) -> Result<Vec<DownloadStatus>> {
        let mut downloads = Vec::new();
        let mut seen_ids = std::collections::HashSet::new();

        // Scan known directories
        let dirs_to_scan = self.get_known_dirs();
        let goshm_files = scan_for_goshm_files(&dirs_to_scan).await;

        for path in goshm_files {
            if let Ok(bytes) = tokio::fs::read(&path).await {
                if !bytes.is_empty() {
                    if let Ok(meta) = self.deserialize_meta(&bytes) {
                        if let Ok((status, _segments)) = self.meta_to_status(&meta) {
                            // Avoid duplicates
                            if seen_ids.insert(status.id) {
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
        // Find the download first to get its path
        if let Some(status) = self.load_download(id).await? {
            let path = meta_path_from_status(&status);
            if path.exists() {
                tokio::fs::remove_file(&path).await.map_err(|e| {
                    EngineError::storage(
                        StorageErrorKind::Io,
                        path.clone(),
                        format!("Failed to delete meta file: {}", e),
                    )
                })?;
            }
        }
        Ok(())
    }

    async fn save_segments(&self, id: DownloadId, segments: &[Segment]) -> Result<()> {
        let status = self
            .load_download(id)
            .await?
            .ok_or_else(|| EngineError::NotFound(id.to_string()))?;

        let path = meta_path_from_status(&status);

        let mut meta = self.status_to_meta(&status, segments)?;
        meta.touch();
        let bytes = self.serialize_meta(&meta)?;

        // Atomic write: write to temp file (in same directory), then rename
        let temp_path = path.with_extension("goshm.tmp");

        tokio::fs::write(&temp_path, &bytes).await.map_err(|e| {
            EngineError::storage(
                StorageErrorKind::Io,
                temp_path.clone(),
                format!("Failed to write temp file: {}", e),
            )
        })?;

        tokio::fs::rename(&temp_path, &path).await.map_err(|e| {
            EngineError::storage(
                StorageErrorKind::Io,
                path.clone(),
                format!("Failed to rename temp file: {}", e),
            )
        })?;

        Ok(())
    }

    async fn load_segments(&self, id: DownloadId) -> Result<Vec<Segment>> {
        // Find the download first
        if let Some(status) = self.load_download(id).await? {
            let path = meta_path_from_status(&status);

            if !path.exists() {
                return Ok(Vec::new());
            }

            let bytes = tokio::fs::read(&path).await.map_err(|e| {
                EngineError::storage(
                    StorageErrorKind::Io,
                    path.clone(),
                    format!("Failed to read meta file: {}", e),
                )
            })?;

            if bytes.is_empty() {
                return Ok(Vec::new());
            }

            let meta = self.deserialize_meta(&bytes)?;
            let (_status, segments) = self.meta_to_status(&meta)?;

            return Ok(segments);
        }

        Ok(Vec::new())
    }

    async fn delete_segments(&self, id: DownloadId) -> Result<()> {
        // Segments are stored in the same file, so we update with empty segments
        let empty_segments: Vec<Segment> = vec![];
        self.save_segments(id, &empty_segments).await?;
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
        // FileStorage doesn't need a central directory
        Ok(())
    }

    async fn compact(&self) -> Result<()> {
        // No-op for file storage
        Ok(())
    }
}
