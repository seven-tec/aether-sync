use crate::wal::LogEntry;

/// A custom, structured error type for storage provider operations.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub enum StorageError {
    Database(String),
    NotFound(String),
    Serialization(String),
    Custom(String),
}

impl std::fmt::Display for StorageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StorageError::Database(msg) => write!(f, "Database error: {}", msg),
            StorageError::NotFound(msg) => write!(f, "Not found: {}", msg),
            StorageError::Serialization(msg) => write!(f, "Serialization error: {}", msg),
            StorageError::Custom(msg) => write!(f, "Custom storage error: {}", msg),
        }
    }
}

impl std::error::Error for StorageError {}

/// Trait defining the operations required for backing up WAL entries and
/// managing system sync state. Since the underlying operations (e.g., IndexedDB in WASM,
/// or SQLite/File systems in native platforms) are asynchronous, the trait functions return Futures.
///
/// # Note on `async_fn_in_trait`
/// This trait uses `async fn` syntax intentionally. The primary implementor (`JsStorageProvider`)
/// wraps `wasm_bindgen_futures::JsFuture`, which is `!Send` by design — WASM is single-threaded
/// and has no concept of cross-thread sending. Desugaring to `impl Future + Send` would break
/// that implementation. The lint is suppressed here because we own this trait and accept this constraint.
#[allow(async_fn_in_trait)]
pub trait StorageProvider: Send + Sync + 'static {
    /// Associated error type that is debug-formattable, thread-safe, and sendable.
    type Error: std::fmt::Debug + Send + Sync;

    /// Appends a new write-ahead log (WAL) entry to the persistent store.
    async fn append_wal_entry(&self, entry: &LogEntry) -> Result<(), Self::Error>;

    /// Retrieves all WAL entries that are pending sync (i.e. synced is false).
    async fn get_pending_wal_entries(&self) -> Result<Vec<LogEntry>, Self::Error>;

    /// Marks the specified WAL entries (identified by their UUIDs) as synced.
    async fn mark_wal_entries_synced(&self, ids: &[String]) -> Result<(), Self::Error>;

    /// Saves the serialization of the synchronization/system state.
    async fn save_state(&self, state_json: &str) -> Result<(), Self::Error>;

    /// Loads the stored serialization of the synchronization/system state if it exists.
    async fn load_state(&self) -> Result<Option<String>, Self::Error>;
}
