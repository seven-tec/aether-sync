use crate::storage::StorageProvider;
use crate::hlc::{Timestamp, HLC};
use serde::{Deserialize, Serialize};

/// A single entry in the Write-Ahead Log (WAL).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LogEntry {
    /// Unique identifier for this log entry (UUID v4)
    pub id: String,
    /// Hybrid Logical Clock timestamp representing when the action occurred
    pub timestamp: Timestamp,
    /// The action performed: "CREATE", "UPDATE", or "DELETE"
    pub action: String,
    /// The type of the entity (e.g. "User", "Project")
    pub entity_type: String,
    /// The primary identifier of the entity
    pub entity_id: String,
    /// JSON payload representing the state or changes of the entity
    pub payload: String,
    /// Flag indicating whether this entry has been synchronized with the remote server
    pub synced: bool,
}

/// Errors related to Write-Ahead Log operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WalError {
    /// Error originating from the storage provider layer
    Storage(String),
    /// Validation error (e.g. invalid action name)
    InvalidAction(String),
}

impl std::fmt::Display for WalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WalError::Storage(msg) => write!(f, "Storage error: {}", msg),
            WalError::InvalidAction(msg) => write!(f, "Invalid action: {}", msg),
        }
    }
}

impl std::error::Error for WalError {}

/// The Write-Ahead Log coordinator that manages logging actions prior to database
/// updates, fetching pending entries, and marking entries as synchronized.
pub struct WriteAheadLog<S> {
    storage: S,
    hlc: HLC,
}

impl<S> WriteAheadLog<S>
where
    S: StorageProvider,
{
    /// Creates a new `WriteAheadLog` coordinator with the given storage provider and local HLC.
    pub fn new(storage: S, hlc: HLC) -> Self {
        Self { storage, hlc }
    }

    /// Writes an action to the WAL, automatically generating a new UUID and HLC timestamp.
    ///
    /// The action must be one of "CREATE", "UPDATE", or "DELETE".
    pub async fn write_action(
        &mut self,
        action: String,
        entity_type: String,
        entity_id: String,
        payload: String,
        system_time_ms: u64,
    ) -> Result<Timestamp, WalError> {
        // Validate the action type
        if action != "CREATE" && action != "UPDATE" && action != "DELETE" {
            return Err(WalError::InvalidAction(format!(
                "Action must be CREATE, UPDATE, or DELETE, got: {}",
                action
            )));
        }

        // Get a new monotonic timestamp from the HLC
        let timestamp = self.hlc.now(system_time_ms);
        // Generate a new unique log entry ID
        let id = uuid::Uuid::new_v4().to_string();

        let entry = LogEntry {
            id,
            timestamp: timestamp.clone(),
            action,
            entity_type,
            entity_id,
            payload,
            synced: false,
        };

        // Write the log entry to the underlying storage provider
        self.storage
            .append_wal_entry(&entry)
            .await
            .map_err(|err| WalError::Storage(format!("{:?}", err)))?;

        Ok(timestamp)
    }

    /// Retrieves all WAL entries that are pending synchronization with the remote backend.
    pub async fn get_pending(&self) -> Result<Vec<LogEntry>, WalError> {
        self.storage
            .get_pending_wal_entries()
            .await
            .map_err(|err| WalError::Storage(format!("{:?}", err)))
    }

    /// Marks the given log entry IDs as successfully synchronized.
    pub async fn mark_synced(&mut self, ids: &[String]) -> Result<(), WalError> {
        self.storage
            .mark_wal_entries_synced(ids)
            .await
            .map_err(|err| WalError::Storage(format!("{:?}", err)))
    }

    /// Helper to borrow the underlying storage provider.
    pub fn storage(&self) -> &S {
        &self.storage
    }

    /// Helper to borrow the underlying HLC.
    pub fn hlc(&self) -> &HLC {
        &self.hlc
    }

    /// Helper to borrow the underlying HLC mutably.
    pub fn hlc_mut(&mut self) -> &mut HLC {
        &mut self.hlc
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::StorageError;
    use std::sync::Arc;

    // A minimal, self-contained single-threaded block_on executor using standard library features
    // to execute async functions in unit tests without external runtime dependencies.
    struct DummyWaker;
    impl std::task::Wake for DummyWaker {
        fn wake(self: Arc<Self>) {}
    }

    fn block_on<F: std::future::Future>(mut future: F) -> F::Output {
        let mut future = unsafe { std::pin::Pin::new_unchecked(&mut future) };
        let waker = std::task::Waker::from(Arc::new(DummyWaker));
        let mut cx = std::task::Context::from_waker(&waker);
        loop {
            match future.as_mut().poll(&mut cx) {
                std::task::Poll::Ready(val) => return val,
                std::task::Poll::Pending => {
                    panic!("Future returned Pending, which is not expected for MockStorage");
                }
            }
        }
    }

    #[derive(Debug, Default)]
    struct MockStorage {
        entries: std::sync::Mutex<Vec<LogEntry>>,
        state: std::sync::Mutex<Option<String>>,
    }

    impl MockStorage {
        fn new() -> Self {
            Self {
                entries: std::sync::Mutex::new(Vec::new()),
                state: std::sync::Mutex::new(None),
            }
        }

        fn get_all_entries(&self) -> Vec<LogEntry> {
            self.entries.lock().unwrap().clone()
        }
    }

    impl StorageProvider for MockStorage {
        type Error = StorageError;

        async fn append_wal_entry(&self, entry: &LogEntry) -> Result<(), Self::Error> {
            let mut entries = self.entries.lock().map_err(|_| StorageError::Custom("Lock poison".to_string()))?;
            entries.push(entry.clone());
            Ok(())
        }

        async fn get_pending_wal_entries(&self) -> Result<Vec<LogEntry>, Self::Error> {
            let entries = self.entries.lock().map_err(|_| StorageError::Custom("Lock poison".to_string()))?;
            let pending = entries.iter().filter(|e| !e.synced).cloned().collect();
            Ok(pending)
        }

        async fn mark_wal_entries_synced(&self, ids: &[String]) -> Result<(), Self::Error> {
            let mut entries = self.entries.lock().map_err(|_| StorageError::Custom("Lock poison".to_string()))?;
            for entry in entries.iter_mut() {
                if ids.contains(&entry.id) {
                    entry.synced = true;
                }
            }
            Ok(())
        }

        async fn save_state(&self, state_json: &str) -> Result<(), Self::Error> {
            let mut state = self.state.lock().map_err(|_| StorageError::Custom("Lock poison".to_string()))?;
            *state = Some(state_json.to_string());
            Ok(())
        }

        async fn load_state(&self) -> Result<Option<String>, Self::Error> {
            let state = self.state.lock().map_err(|_| StorageError::Custom("Lock poison".to_string()))?;
            Ok(state.clone())
        }
    }

    #[test]
    fn test_wal_write_action_incremental_timestamps() {
        let storage = MockStorage::new();
        let hlc = HLC::new("node-1".to_string());
        let mut wal = WriteAheadLog::new(storage, hlc);

        let t1 = block_on(wal.write_action(
            "CREATE".to_string(),
            "User".to_string(),
            "user-123".to_string(),
            r#"{"name": "Alice"}"#.to_string(),
            1000,
        )).unwrap();

        let t2 = block_on(wal.write_action(
            "UPDATE".to_string(),
            "User".to_string(),
            "user-123".to_string(),
            r#"{"name": "Alice Cooper"}"#.to_string(),
            1000, // same system time to trigger HLC logic increment
        )).unwrap();

        // Check incremental timestamps
        assert_eq!(t1.physical, 1000);
        assert_eq!(t1.logical, 0);
        assert_eq!(t2.physical, 1000);
        assert_eq!(t2.logical, 1);
        assert!(t2 > t1);

        // Check pending entries
        let pending = block_on(wal.get_pending()).unwrap();
        assert_eq!(pending.len(), 2);
        assert_eq!(pending[0].action, "CREATE");
        assert_eq!(pending[0].entity_id, "user-123");
        assert_eq!(pending[0].payload, r#"{"name": "Alice"}"#);
        assert_eq!(pending[0].synced, false);

        assert_eq!(pending[1].action, "UPDATE");
        assert_eq!(pending[1].entity_id, "user-123");
        assert_eq!(pending[1].payload, r#"{"name": "Alice Cooper"}"#);
        assert_eq!(pending[1].synced, false);
    }

    #[test]
    fn test_wal_mark_synced() {
        let storage = MockStorage::new();
        let hlc = HLC::new("node-1".to_string());
        let mut wal = WriteAheadLog::new(storage, hlc);

        let _t1 = block_on(wal.write_action(
            "CREATE".to_string(),
            "User".to_string(),
            "user-1".to_string(),
            r#"{"name": "Bob"}"#.to_string(),
            1000,
        )).unwrap();

        let _t2 = block_on(wal.write_action(
            "DELETE".to_string(),
            "User".to_string(),
            "user-1".to_string(),
            "".to_string(),
            1001,
        )).unwrap();

        // Get the pending entries to fetch their IDs
        let pending_before = block_on(wal.get_pending()).unwrap();
        assert_eq!(pending_before.len(), 2);
        let id1 = pending_before[0].id.clone();
        let id2 = pending_before[1].id.clone();

        // Mark only the first one synced
        block_on(wal.mark_synced(&[id1.clone()])).unwrap();

        // Pending list should only contain the second entry now
        let pending_after = block_on(wal.get_pending()).unwrap();
        assert_eq!(pending_after.len(), 1);
        assert_eq!(pending_after[0].id, id2);

        // In-storage verification
        let all_entries = wal.storage().get_all_entries();
        assert_eq!(all_entries.len(), 2);
        
        let entry1 = all_entries.iter().find(|e| e.id == id1).unwrap();
        assert!(entry1.synced);

        let entry2 = all_entries.iter().find(|e| e.id == id2).unwrap();
        assert!(!entry2.synced);
    }

    #[test]
    fn test_wal_invalid_action() {
        let storage = MockStorage::new();
        let hlc = HLC::new("node-1".to_string());
        let mut wal = WriteAheadLog::new(storage, hlc);

        let res = block_on(wal.write_action(
            "INVALID_ACTION".to_string(),
            "User".to_string(),
            "user-1".to_string(),
            "".to_string(),
            1000,
        ));

        assert!(res.is_err());
        let err = res.unwrap_err();
        assert!(err.to_string().contains("Invalid action"));
    }
}
