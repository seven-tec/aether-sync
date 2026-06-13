use std::collections::HashMap;
use crate::hlc::Timestamp;
use crate::wal::LogEntry;

/// A Vector Clock representing the versions of data seen per client node.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct VectorClock {
    pub clock: HashMap<String, Timestamp>,
}

impl VectorClock {
    /// Creates a new empty VectorClock.
    pub fn new() -> Self {
        Self {
            clock: HashMap::new(),
        }
    }

    /// Updates the vector clock with a timestamp.
    /// If the node's registered timestamp is smaller than the input or doesn't exist, updates it.
    pub fn update(&mut self, timestamp: &Timestamp) {
        self.clock
            .entry(timestamp.node_id.clone())
            .and_modify(|existing| {
                if *existing < *timestamp {
                    *existing = timestamp.clone();
                }
            })
            .or_insert_with(|| timestamp.clone());
    }

    /// Returns true if the vector clock contains a timestamp for this node that is greater than or equal to the input.
    pub fn contains(&self, timestamp: &Timestamp) -> bool {
        if let Some(existing) = self.clock.get(&timestamp.node_id) {
            existing >= timestamp
        } else {
            false
        }
    }
}

impl Default for VectorClock {
    fn default() -> Self {
        Self::new()
    }
}

/// A request from a client to initiate synchronization.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct SyncRequest {
    pub sender_id: String,
    pub vector_clock: VectorClock,
}

/// A response from a client/server containing missing log entries.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct SyncResponse {
    pub sender_id: String,
    pub vector_clock: VectorClock,
    pub missing_entries: Vec<LogEntry>,
}

/// Core delta synchronizer logic: given a list of log entries and a remote VectorClock,
/// filter entries that are missing from the remote clock.
pub fn get_missing_entries(entries: &[LogEntry], remote_clock: &VectorClock) -> Vec<LogEntry> {
    entries
        .iter()
        .filter(|entry| !remote_clock.contains(&entry.timestamp))
        .cloned()
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_vector_clock_update_and_contains() {
        let mut vc = VectorClock::new();

        let t1 = Timestamp {
            physical: 1000,
            logical: 0,
            node_id: "node-1".to_string(),
        };
        let t2 = Timestamp {
            physical: 1000,
            logical: 1,
            node_id: "node-1".to_string(),
        };
        let t3 = Timestamp {
            physical: 1000,
            logical: 0,
            node_id: "node-2".to_string(),
        };

        // Initially contains nothing
        assert!(!vc.contains(&t1));

        // Update with t1
        vc.update(&t1);
        assert!(vc.contains(&t1));
        assert!(!vc.contains(&t2)); // t2 is newer than t1

        // Update with older or same timestamp (should not downgrade/change)
        vc.update(&t1);
        assert!(vc.contains(&t1));

        // Update with t2
        vc.update(&t2);
        assert!(vc.contains(&t1));
        assert!(vc.contains(&t2));

        // Contains checks for other nodes
        assert!(!vc.contains(&t3));
        vc.update(&t3);
        assert!(vc.contains(&t3));
    }

    #[test]
    fn test_get_missing_entries() {
        let t1 = Timestamp {
            physical: 1000,
            logical: 0,
            node_id: "node-1".to_string(),
        };
        let t2 = Timestamp {
            physical: 1000,
            logical: 1,
            node_id: "node-1".to_string(),
        };
        let t3 = Timestamp {
            physical: 1000,
            logical: 0,
            node_id: "node-2".to_string(),
        };

        let e1 = LogEntry {
            id: "1".to_string(),
            timestamp: t1.clone(),
            action: "CREATE".to_string(),
            entity_type: "User".to_string(),
            entity_id: "u1".to_string(),
            payload: "{}".to_string(),
            synced: false,
        };
        let e2 = LogEntry {
            id: "2".to_string(),
            timestamp: t2.clone(),
            action: "UPDATE".to_string(),
            entity_type: "User".to_string(),
            entity_id: "u1".to_string(),
            payload: "{}".to_string(),
            synced: false,
        };
        let e3 = LogEntry {
            id: "3".to_string(),
            timestamp: t3.clone(),
            action: "CREATE".to_string(),
            entity_type: "User".to_string(),
            entity_id: "u2".to_string(),
            payload: "{}".to_string(),
            synced: false,
        };

        let local_entries = vec![e1.clone(), e2.clone(), e3.clone()];

        let mut remote_vc = VectorClock::new();
        remote_vc.update(&t1); // remote has t1 only

        let missing = get_missing_entries(&local_entries, &remote_vc);
        assert_eq!(missing.len(), 2);
        assert_eq!(missing[0].id, "2");
        assert_eq!(missing[1].id, "3");
    }
}
