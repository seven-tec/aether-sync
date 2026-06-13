use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::fmt;

/// A Hybrid Logical Clock (HLC) timestamp, representing a point in time
/// combining physical time, logical counter, and node ID.
#[derive(Debug, Clone, Serialize, Deserialize, Eq, PartialEq)]
pub struct Timestamp {
    /// Physical component (milliseconds since epoch)
    pub physical: u64,
    /// Logical component (monotonically increasing counter for events within the same physical millisecond)
    pub logical: u32,
    /// Unique identifier of the node that generated this timestamp
    pub node_id: String,
}

impl Ord for Timestamp {
    fn cmp(&self, other: &Self) -> Ordering {
        self.physical
            .cmp(&other.physical)
            .then_with(|| self.logical.cmp(&other.logical))
            .then_with(|| self.node_id.cmp(&other.node_id))
    }
}

impl PartialOrd for Timestamp {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:013}:{}:{:#}", self.physical, self.logical, self.node_id)
    }
}

/// A Hybrid Logical Clock (HLC) instance for a local node.
#[derive(Debug, Clone)]
pub struct HLC {
    /// Local node's physical time component (highest seen physical time)
    pub physical: u64,
    /// Local node's logical counter component
    pub logical: u32,
    /// Unique identifier of this node
    pub node_id: String,
}

impl HLC {
    /// Creates a new HLC initialized to zero physical time and zero logical counter.
    pub fn new(node_id: String) -> Self {
        Self {
            physical: 0,
            logical: 0,
            node_id,
        }
    }

    /// Generates a new timestamp for a local event.
    ///
    /// If the `system_time_ms` is greater than the HLC's physical time,
    /// it updates the physical time to `system_time_ms` and resets the logical counter to 0.
    /// Otherwise, it increments the logical counter.
    pub fn now(&mut self, system_time_ms: u64) -> Timestamp {
        let l_new = self.physical.max(system_time_ms);
        if l_new == self.physical {
            self.logical += 1;
        } else {
            self.physical = l_new;
            self.logical = 0;
        }
        Timestamp {
            physical: self.physical,
            logical: self.logical,
            node_id: self.node_id.clone(),
        }
    }

    /// Updates the HLC state with an incoming remote timestamp.
    ///
    /// Ensures that the next generated timestamp will be causally after the incoming timestamp,
    /// the local HLC's current state, and the local physical `system_time_ms`.
    pub fn update(&mut self, incoming: &Timestamp, system_time_ms: u64) -> Timestamp {
        let l_new = self.physical.max(incoming.physical).max(system_time_ms);
        
        if l_new == self.physical && l_new == incoming.physical {
            self.logical = self.logical.max(incoming.logical) + 1;
        } else if l_new == self.physical {
            self.logical += 1;
        } else if l_new == incoming.physical {
            self.logical = incoming.logical + 1;
        } else {
            self.logical = 0;
        }
        
        self.physical = l_new;
        
        Timestamp {
            physical: self.physical,
            logical: self.logical,
            node_id: self.node_id.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_hlc_now_monotonic() {
        let mut hlc = HLC::new("node-1".to_string());
        
        // Initial state
        let t1 = hlc.now(100);
        assert_eq!(t1.physical, 100);
        assert_eq!(t1.logical, 0);
        assert_eq!(t1.node_id, "node-1");

        // Same physical time ticks the logical counter
        let t2 = hlc.now(100);
        assert_eq!(t2.physical, 100);
        assert_eq!(t2.logical, 1);

        // System clock moves forward
        let t3 = hlc.now(105);
        assert_eq!(t3.physical, 105);
        assert_eq!(t3.logical, 0);

        // System clock goes backward (clock drift)
        let t4 = hlc.now(100);
        assert_eq!(t4.physical, 105); // preserves physical time
        assert_eq!(t4.logical, 1);    // increments logical counter

        // Monotonicity check
        assert!(t2 > t1);
        assert!(t3 > t2);
        assert!(t4 > t3);
    }

    #[test]
    fn test_hlc_update() {
        let mut hlc = HLC::new("node-1".to_string());
        
        // Local clock starts at 100
        hlc.now(100);

        // Scenario 1: Incoming timestamp has a smaller physical time
        let incoming1 = Timestamp {
            physical: 90,
            logical: 10,
            node_id: "node-2".to_string(),
        };
        let t1 = hlc.update(&incoming1, 100);
        assert_eq!(t1.physical, 100);
        assert_eq!(t1.logical, 1);
        assert!(t1 > incoming1);

        // Scenario 2: Incoming timestamp has same physical time but higher logical counter
        let incoming2 = Timestamp {
            physical: 100,
            logical: 5,
            node_id: "node-2".to_string(),
        };
        let t2 = hlc.update(&incoming2, 100);
        assert_eq!(t2.physical, 100);
        assert_eq!(t2.logical, 6);
        assert!(t2 > incoming2);

        // Scenario 3: Incoming timestamp has future physical time
        let incoming3 = Timestamp {
            physical: 150,
            logical: 2,
            node_id: "node-2".to_string(),
        };
        let t3 = hlc.update(&incoming3, 100);
        assert_eq!(t3.physical, 150);
        assert_eq!(t3.logical, 3);
        assert!(t3 > incoming3);

        // Scenario 4: Update with system clock greater than both local and incoming
        let incoming4 = Timestamp {
            physical: 150,
            logical: 5,
            node_id: "node-2".to_string(),
        };
        // system_time is 200
        let t4 = hlc.update(&incoming4, 200);
        assert_eq!(t4.physical, 200);
        assert_eq!(t4.logical, 0);
        assert!(t4 > incoming4);
    }

    #[test]
    fn test_timestamp_ordering() {
        let t1 = Timestamp { physical: 100, logical: 0, node_id: "a".to_string() };
        let t2 = Timestamp { physical: 100, logical: 1, node_id: "a".to_string() };
        let t3 = Timestamp { physical: 100, logical: 1, node_id: "b".to_string() };
        let t4 = Timestamp { physical: 101, logical: 0, node_id: "a".to_string() };

        assert!(t1 < t2);
        assert!(t2 < t3); // node_id breaks ties
        assert!(t3 < t4);
    }

    #[test]
    fn test_serde_serialization() {
        let t = Timestamp { physical: 123456789, logical: 42, node_id: "node_abc".to_string() };
        let serialized = serde_json::to_string(&t).unwrap();
        let deserialized: Timestamp = serde_json::from_str(&serialized).unwrap();
        assert_eq!(t, deserialized);
    }
}
