use std::collections::HashMap;
use serde::{Deserialize, Serialize};
use crate::hlc::Timestamp;

/// A Last-Write-Wins (LWW) Register CRDT.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LWWRegister<T> {
    pub value: T,
    pub timestamp: Timestamp,
}

impl<T> LWWRegister<T> {
    /// Creates a new LWWRegister with the given initial value and timestamp.
    pub fn new(value: T, timestamp: Timestamp) -> Self {
        Self { value, timestamp }
    }
}

impl<T: Clone> LWWRegister<T> {
    /// Updates the register's value if the new timestamp is strictly greater than the current timestamp.
    /// Returns true if updated, false otherwise.
    pub fn update(&mut self, value: T, timestamp: Timestamp) -> bool {
        if timestamp > self.timestamp {
            self.value = value;
            self.timestamp = timestamp;
            true
        } else {
            false
        }
    }

    /// Merges this register with another, keeping the value with the higher timestamp.
    /// Returns true if this register's value/timestamp changed.
    pub fn merge(&mut self, other: &Self) -> bool {
        if other.timestamp > self.timestamp {
            self.value = other.value.clone();
            self.timestamp = other.timestamp.clone();
            true
        } else {
            false
        }
    }
}

/// An entry inside the Observed-Remove Map (ORMap).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MapEntry<V> {
    pub register: LWWRegister<V>,
    pub deleted_at: Option<Timestamp>,
}

/// An Observed-Remove Map (ORMap) CRDT, based on LWW-Element-Set.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ORMap<K, V>
where
    K: Eq + std::hash::Hash,
{
    pub entries: HashMap<K, MapEntry<V>>,
}

impl<K, V> ORMap<K, V>
where
    K: Eq + std::hash::Hash,
{
    /// Creates a new empty ORMap.
    pub fn new() -> Self {
        Self {
            entries: HashMap::new(),
        }
    }
}

impl<K, V> Default for ORMap<K, V>
where
    K: Eq + std::hash::Hash,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<K, V> ORMap<K, V>
where
    K: std::hash::Hash + Eq + Clone,
    V: Clone + PartialEq,
{
    /// Inserts or updates a value for the given key at a specific timestamp.
    /// If the key already exists:
    /// - The register is updated if the new timestamp is higher than the register's current timestamp.
    /// - The deletion tombstone is cleared if the new timestamp is higher than both the register's current timestamp
    ///   and the tombstone's deletion timestamp.
    /// Returns true if the entry was modified or inserted.
    pub fn insert(&mut self, key: K, value: V, timestamp: Timestamp) -> bool {
        match self.entries.get_mut(&key) {
            None => {
                let entry = MapEntry {
                    register: LWWRegister::new(value, timestamp),
                    deleted_at: None,
                };
                self.entries.insert(key, entry);
                true
            }
            Some(entry) => {
                let is_higher_than_register = timestamp > entry.register.timestamp;
                let is_higher_than_deleted = match &entry.deleted_at {
                    Some(del_ts) => timestamp > *del_ts,
                    None => false,
                };

                let reg_updated = entry.register.update(value, timestamp);

                let del_cleared = if is_higher_than_register && is_higher_than_deleted {
                    entry.deleted_at = None;
                    true
                } else {
                    false
                };

                reg_updated || del_cleared
            }
        }
    }

    /// Marks a key as deleted with a given timestamp.
    /// The deletion is only applied if the timestamp is strictly greater than the register's timestamp
    /// and any existing deletion timestamp.
    /// Returns true if marked deleted.
    pub fn remove(&mut self, key: &K, timestamp: Timestamp) -> bool {
        if let Some(entry) = self.entries.get_mut(key) {
            let is_higher_than_register = timestamp > entry.register.timestamp;
            let is_higher_than_deleted = match &entry.deleted_at {
                Some(del_ts) => timestamp > *del_ts,
                None => true,
            };

            if is_higher_than_register && is_higher_than_deleted {
                entry.deleted_at = Some(timestamp);
                true
            } else {
                false
            }
        } else {
            false
        }
    }

    /// Returns a reference to the value of the key if it exists and is not marked deleted.
    pub fn get(&self, key: &K) -> Option<&V> {
        self.entries.get(key).and_then(|entry| {
            if entry.deleted_at.is_none() {
                Some(&entry.register.value)
            } else {
                None
            }
        })
    }

    /// Returns true if the key is marked deleted (has an active deletion tombstone).
    pub fn is_deleted(&self, key: &K) -> bool {
        self.entries
            .get(key)
            .map_or(false, |entry| entry.deleted_at.is_some())
    }

    /// Merges another ORMap into this one.
    /// For each key:
    /// - Merges the LWWRegisters (taking the one with the higher timestamp).
    /// - Retains the highest `deleted_at` timestamp if present.
    /// Returns true if this map was modified.
    pub fn merge(&mut self, other: &Self) -> bool {
        let mut changed = false;

        // Merge keys present in both maps
        for (key, self_entry) in self.entries.iter_mut() {
            if let Some(other_entry) = other.entries.get(key) {
                let reg_changed = self_entry.register.merge(&other_entry.register);

                let merged_deleted_at = match (&self_entry.deleted_at, &other_entry.deleted_at) {
                    (Some(ts1), Some(ts2)) => Some(std::cmp::max(ts1.clone(), ts2.clone())),
                    (Some(ts), None) => Some(ts.clone()),
                    (None, Some(ts)) => Some(ts.clone()),
                    (None, None) => None,
                };

                let del_changed = if merged_deleted_at != self_entry.deleted_at {
                    self_entry.deleted_at = merged_deleted_at;
                    true
                } else {
                    false
                };

                if reg_changed || del_changed {
                    changed = true;
                }
            }
        }

        // Add keys present only in other map
        for (key, other_entry) in other.entries.iter() {
            if !self.entries.contains_key(key) {
                self.entries.insert(key.clone(), other_entry.clone());
                changed = true;
            }
        }

        changed
    }

    /// Physically removes tombstones (entries marked deleted) whose age exceeds `ttl_ms`.
    /// The age of the tombstone is calculated as the difference between `current_time_ms`
    /// and the physical component of the deletion timestamp.
    /// Returns the number of pruned items.
    pub fn prune_tombstones(&mut self, current_time_ms: u64, ttl_ms: u64) -> usize {
        let initial_len = self.entries.len();
        self.entries.retain(|_, entry| {
            if let Some(ref del_ts) = entry.deleted_at {
                let elapsed = current_time_ms.saturating_sub(del_ts.physical);
                elapsed <= ttl_ms
            } else {
                true
            }
        });
        initial_len - self.entries.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_lww_register_updates_and_merging() {
        let t1 = Timestamp { physical: 100, logical: 0, node_id: "a".to_string() };
        let t2 = Timestamp { physical: 100, logical: 1, node_id: "a".to_string() };
        let t3 = Timestamp { physical: 100, logical: 1, node_id: "b".to_string() }; // t3 > t2 because "b" > "a"
        let t4 = Timestamp { physical: 101, logical: 0, node_id: "a".to_string() };

        let mut reg = LWWRegister::new("initial".to_string(), t2.clone());

        // Update with older timestamp should fail
        assert!(!reg.update("older".to_string(), t1.clone()));
        assert_eq!(reg.value, "initial");

        // Update with same timestamp should fail
        assert!(!reg.update("same".to_string(), t2.clone()));
        assert_eq!(reg.value, "initial");

        // Update with newer timestamp should succeed
        assert!(reg.update("newer".to_string(), t4.clone()));
        assert_eq!(reg.value, "newer");
        assert_eq!(reg.timestamp, t4);

        // Merge tests
        let mut reg_a = LWWRegister::new("val_a".to_string(), t2.clone());
        let reg_b = LWWRegister::new("val_b".to_string(), t3.clone()); // higher node id tie-breaker

        assert!(reg_a.merge(&reg_b));
        assert_eq!(reg_a.value, "val_b");
        assert_eq!(reg_a.timestamp, t3);

        // Merge with older should do nothing
        let reg_old = LWWRegister::new("val_old".to_string(), t1.clone());
        assert!(!reg_a.merge(&reg_old));
        assert_eq!(reg_a.value, "val_b");
    }

    #[test]
    fn test_or_map_insert_remove_get() {
        let t1 = Timestamp { physical: 100, logical: 0, node_id: "a".to_string() };
        let t2 = Timestamp { physical: 150, logical: 0, node_id: "a".to_string() };
        let t3 = Timestamp { physical: 200, logical: 0, node_id: "a".to_string() };
        let t4 = Timestamp { physical: 250, logical: 0, node_id: "a".to_string() };

        let mut map = ORMap::new();

        // Initially key shouldn't exist
        assert_eq!(map.get(&"key1"), None);
        assert!(!map.is_deleted(&"key1"));

        // Insert at t2
        assert!(map.insert("key1", "val1".to_string(), t2.clone()));
        assert_eq!(map.get(&"key1"), Some(&"val1".to_string()));
        assert!(!map.is_deleted(&"key1"));

        // Insert older (t1) should not change
        assert!(!map.insert("key1", "val_old".to_string(), t1.clone()));
        assert_eq!(map.get(&"key1"), Some(&"val1".to_string()));

        // Insert newer (t3) should change
        assert!(map.insert("key1", "val2".to_string(), t3.clone()));
        assert_eq!(map.get(&"key1"), Some(&"val2".to_string()));

        // Remove at t4
        assert!(map.remove(&"key1", t4.clone()));
        assert_eq!(map.get(&"key1"), None);
        assert!(map.is_deleted(&"key1"));

        // Remove again with older timestamp should fail
        assert!(!map.remove(&"key1", t3.clone()));
        assert_eq!(map.get(&"key1"), None);
        assert!(map.is_deleted(&"key1"));

        // Insert at t4 logical 1 (newer than removal)
        let t5 = Timestamp { physical: 250, logical: 1, node_id: "a".to_string() };
        assert!(map.insert("key1", "val3".to_string(), t5.clone()));
        assert_eq!(map.get(&"key1"), Some(&"val3".to_string()));
        assert!(!map.is_deleted(&"key1"));
    }

    #[test]
    fn test_or_map_merge_conflicts() {
        let t100 = Timestamp { physical: 100, logical: 0, node_id: "a".to_string() };
        let t150 = Timestamp { physical: 150, logical: 0, node_id: "a".to_string() };
        let t200 = Timestamp { physical: 200, logical: 0, node_id: "a".to_string() };
        let t250 = Timestamp { physical: 250, logical: 0, node_id: "a".to_string() };

        let mut map1 = ORMap::new();
        let mut map2 = ORMap::new();

        // k1: concurrent insertions, map2 has higher timestamp
        map1.insert("k1", "v1_1".to_string(), t100.clone());
        map2.insert("k1", "v1_2".to_string(), t150.clone());

        // k2: map1 insert is newer, map2 remove is even newer
        map1.insert("k2", "v2_1".to_string(), t200.clone());
        map2.insert("k2", "v2_2".to_string(), t100.clone());
        map2.remove(&"k2", t250.clone());

        // k3: only in map1
        map1.insert("k3", "v3".to_string(), t100.clone());

        // k4: only in map2
        map2.insert("k4", "v4".to_string(), t150.clone());

        // Merge map2 into map1
        assert!(map1.merge(&map2));

        // Verify key values
        assert_eq!(map1.get(&"k1"), Some(&"v1_2".to_string()));
        assert_eq!(map1.get(&"k2"), None);
        assert!(map1.is_deleted(&"k2"));
        assert_eq!(map1.get(&"k3"), Some(&"v3".to_string()));
        assert_eq!(map1.get(&"k4"), Some(&"v4".to_string()));

        // Merging again should not change anything
        assert!(!map1.merge(&map2));
    }

    #[test]
    fn test_or_map_tombstone_pruning() {
        let t100 = Timestamp { physical: 100, logical: 0, node_id: "a".to_string() };
        let t110 = Timestamp { physical: 110, logical: 0, node_id: "a".to_string() };
        let t200 = Timestamp { physical: 200, logical: 0, node_id: "a".to_string() };
        let t210 = Timestamp { physical: 210, logical: 0, node_id: "a".to_string() };
        let t300 = Timestamp { physical: 300, logical: 0, node_id: "a".to_string() };

        let mut map = ORMap::new();

        map.insert("k1", "v1".to_string(), t100.clone());
        map.insert("k2", "v2".to_string(), t200.clone());
        map.insert("k3", "v3".to_string(), t300.clone());

        // Delete k1 at t110 (> t100), k2 at t210 (> t200).
        // remove() requires timestamp > register.timestamp to apply the tombstone.
        assert!(map.remove(&"k1", t110.clone()));
        assert!(map.remove(&"k2", t210.clone()));

        // Current time is 350, TTL is 200 ms.
        // k1: deleted_at.physical = 110. elapsed = 350 - 110 = 240 > 200 -> prune
        // k2: deleted_at.physical = 210. elapsed = 350 - 210 = 140 <= 200 -> keep
        let pruned = map.prune_tombstones(350, 200);
        assert_eq!(pruned, 1); // Only k1 should be pruned

        // k1 should be completely removed from entries HashMap
        assert!(!map.entries.contains_key(&"k1"));

        // k2 should still exist as a tombstone
        assert!(map.entries.contains_key(&"k2"));
        assert!(map.is_deleted(&"k2"));

        // k3 is not deleted, so it should still exist and be active
        assert!(map.entries.contains_key(&"k3"));
        assert_eq!(map.get(&"k3"), Some(&"v3".to_string()));
    }
}
