//! Serializable metadata structures for file-based storage

use serde::{Deserialize, Serialize};

/// Current schema version
pub const CURRENT_VERSION: u16 = 1;

/// Versioned metadata format for forward compatibility
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct DownloadMeta {
    /// Schema version for migration support
    pub version: u16,
    /// Download ID (UUID as string)
    pub id: String,
    /// Download URL
    pub url: String,
    /// Target filename
    pub filename: String,
    /// Save directory
    pub save_dir: String,
    /// Total file size
    pub total_size: Option<u64>,
    /// Downloaded bytes
    pub completed_size: u64,
    /// Download state
    pub state: DownloadStateMeta,
    /// Segment progress (for HTTP resume)
    pub segments: Vec<SegmentMeta>,
    /// Creation timestamp (RFC 3339)
    pub created_at: String,
    /// Last update timestamp (RFC 3339)
    pub updated_at: String,
    /// User agent (optional)
    pub user_agent: Option<String>,
    /// Referer (optional)
    pub referer: Option<String>,
    /// ETag for validation
    pub etag: Option<String>,
    /// Last-Modified header
    pub last_modified: Option<String>,
    /// Download priority
    pub priority: u8,
    /// Checksum algorithm
    pub checksum_algo: Option<String>,
    /// Expected checksum
    pub checksum_expected: Option<String>,
}

impl DownloadMeta {
    /// Create new metadata with current version
    pub fn new(id: String, url: String, filename: String, save_dir: String) -> Self {
        let now = chrono::Utc::now().to_rfc3339();
        Self {
            version: CURRENT_VERSION,
            id,
            url,
            filename,
            save_dir,
            total_size: None,
            completed_size: 0,
            state: DownloadStateMeta::Queued,
            segments: Vec::new(),
            created_at: now.clone(),
            updated_at: now,
            user_agent: None,
            referer: None,
            etag: None,
            last_modified: None,
            priority: 5, // Default priority
            checksum_algo: None,
            checksum_expected: None,
        }
    }

    /// Update the updated_at timestamp
    pub fn touch(&mut self) {
        self.updated_at = chrono::Utc::now().to_rfc3339();
    }
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum DownloadStateMeta {
    Queued,
    Connecting,
    Downloading,
    Paused,
    Completed,
    Error { kind: String, message: String },
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct SegmentMeta {
    /// Segment index
    pub index: usize,
    /// Start byte (inclusive)
    pub start: u64,
    /// End byte (inclusive)
    pub end: u64,
    /// Bytes downloaded in this segment
    pub downloaded: u64,
    /// Segment state
    pub state: SegmentStateMeta,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum SegmentStateMeta {
    Pending,
    Downloading,
    Completed,
}

/// Migration support for different versions
pub fn migrate_meta(bytes: &[u8]) -> Result<DownloadMeta, postcard::Error> {
    // For now, just try to deserialize as current version
    // Future: check version field and migrate older formats
    postcard::from_bytes(bytes)
}
