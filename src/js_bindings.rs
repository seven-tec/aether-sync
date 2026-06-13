use wasm_bindgen::prelude::*;
use wasm_bindgen::JsCast;
use crate::storage::{StorageProvider, StorageError};
use crate::wal::{LogEntry, WriteAheadLog};
use crate::crdt::ORMap;
use crate::hlc::HLC;
use crate::protocol::{VectorClock, SyncRequest, SyncResponse};

/// Helper to convert a JS error/value to a Rust String.
fn js_val_to_string(val: &JsValue) -> String {
    if val.is_string() {
        val.as_string().unwrap_or_default()
    } else if let Some(s) = val.as_string() {
        s
    } else if let Ok(s) = js_sys::JSON::stringify(val) {
        s.as_string().unwrap_or_else(|| "Unknown JS value".to_string())
    } else {
        format!("{:?}", val)
    }
}

/// A wrapper around a JavaScript object implementing the storage provider interface.
/// In WASM contexts, JS values are single-threaded, but the storage trait requires Send + Sync.
/// Since WASM is single-threaded, we can implement unsafe Send + Sync marker traits.
#[derive(Clone)]
pub struct JsStorageProvider(pub JsValue);

unsafe impl Send for JsStorageProvider {}
unsafe impl Sync for JsStorageProvider {}

impl JsStorageProvider {
    /// Dynamically calls a JS method on the underlying object.
    /// Handles both synchronous and asynchronous JS functions by resolving the returned promise.
    async fn call_js_method(&self, method_name: &str, args: js_sys::Array) -> Result<JsValue, StorageError> {
        let method = js_sys::Reflect::get(&self.0, &JsValue::from_str(method_name))
            .map_err(|err| StorageError::Custom(format!("Method {} not found: {}", method_name, js_val_to_string(&err))))?;
        
        if !method.is_function() {
            return Err(StorageError::Custom(format!("Property {} is not a function", method_name)));
        }
        
        let func = method.unchecked_into::<js_sys::Function>();
        let result_val = js_sys::Reflect::apply(&func, &self.0, &args)
            .map_err(|err| StorageError::Custom(format!("Error calling {}: {}", method_name, js_val_to_string(&err))))?;
        
        if result_val.is_undefined() || result_val.is_null() {
            return Ok(result_val);
        }
        
        // Wrap/Resolve to a promise in case the function was async, and await it
        let promise = js_sys::Promise::resolve(&result_val);
        let awaited = wasm_bindgen_futures::JsFuture::from(promise)
            .await
            .map_err(|err| StorageError::Custom(format!("Promise rejected in {}: {}", method_name, js_val_to_string(&err))))?;
            
        Ok(awaited)
    }
}

impl StorageProvider for JsStorageProvider {
    type Error = StorageError;

    async fn append_wal_entry(&self, entry: &LogEntry) -> Result<(), Self::Error> {
        let json_str = serde_json::to_string(entry)
            .map_err(|err| StorageError::Serialization(err.to_string()))?;
        
        let js_obj = js_sys::JSON::parse(&json_str)
            .map_err(|err| StorageError::Custom(format!("Failed to parse JSON in append_wal_entry: {}", js_val_to_string(&err))))?;
        
        let args = js_sys::Array::new();
        args.push(&js_obj);
        
        self.call_js_method("append_wal_entry", args).await?;
        Ok(())
    }

    async fn get_pending_wal_entries(&self) -> Result<Vec<LogEntry>, Self::Error> {
        let args = js_sys::Array::new();
        let js_val = self.call_js_method("get_pending_wal_entries", args).await?;
        
        if js_val.is_null() || js_val.is_undefined() {
            return Ok(Vec::new());
        }
        
        let json_val = js_sys::JSON::stringify(&js_val)
            .map_err(|err| StorageError::Custom(format!("Failed to stringify pending entries: {}", js_val_to_string(&err))))?;
            
        if json_val.is_null() || json_val.is_undefined() {
            return Ok(Vec::new());
        }
        
        let json_str = json_val.as_string()
            .ok_or_else(|| StorageError::Serialization("Failed to convert JSON to string".to_string()))?;
            
        let entries: Vec<LogEntry> = serde_json::from_str(&json_str)
            .map_err(|err| StorageError::Serialization(err.to_string()))?;
            
        Ok(entries)
    }

    async fn mark_wal_entries_synced(&self, ids: &[String]) -> Result<(), Self::Error> {
        let js_array = js_sys::Array::new();
        for id in ids {
            js_array.push(&JsValue::from_str(id));
        }
        
        let args = js_sys::Array::new();
        args.push(&js_array);
        
        self.call_js_method("mark_wal_entries_synced", args).await?;
        Ok(())
    }

    async fn save_state(&self, state_json: &str) -> Result<(), Self::Error> {
        let args = js_sys::Array::new();
        args.push(&JsValue::from_str(state_json));
        
        self.call_js_method("save_state", args).await?;
        Ok(())
    }

    async fn load_state(&self) -> Result<Option<String>, Self::Error> {
        let args = js_sys::Array::new();
        let js_val = self.call_js_method("load_state", args).await?;
        
        if js_val.is_null() || js_val.is_undefined() {
            Ok(None)
        } else {
            let val_str = js_val.as_string()
                .ok_or_else(|| StorageError::Serialization("load_state returned non-string value".to_string()))?;
            Ok(Some(val_str))
        }
    }
}

/// Helper struct to serialize state to storage, including CRDT and HLC info.
#[derive(serde::Serialize, serde::Deserialize)]
struct ConsolidatedState {
    state: ORMap<String, String>,
    hlc_physical: u64,
    hlc_logical: u32,
}

/// The main Aether synchronization engine exposed to JavaScript.
#[wasm_bindgen]
pub struct AetherEngine {
    client_id: String,
    wal: WriteAheadLog<JsStorageProvider>,
    state: ORMap<String, String>,
    loaded: bool,
}

#[wasm_bindgen]
impl AetherEngine {
    /// Constructs a new AetherEngine instance.
    #[wasm_bindgen(constructor)]
    pub fn new(client_id: String, js_storage: JsValue) -> Self {
        let storage = JsStorageProvider(js_storage);
        let hlc = HLC::new(client_id.clone());
        let wal = WriteAheadLog::new(storage, hlc);
        let state = ORMap::new();
        
        Self {
            client_id,
            wal,
            state,
            loaded: false,
        }
    }

    /// Helper to ensure the engine state has been loaded from the underlying storage provider.
    async fn ensure_loaded(&mut self) -> Result<(), JsValue> {
        if !self.loaded {
            if let Some(state_json) = self.wal.storage().load_state().await
                .map_err(|err| JsValue::from_str(&format!("StorageError: {:?}", err)))? {
                if let Ok(consolidated) = serde_json::from_str::<ConsolidatedState>(&state_json) {
                    self.state = consolidated.state;
                    let hlc = self.wal.hlc_mut();
                    hlc.physical = hlc.physical.max(consolidated.hlc_physical);
                    hlc.logical = hlc.logical.max(consolidated.hlc_logical);
                }
            }
            self.loaded = true;
        }
        Ok(())
    }

    /// Mutates the database state, writing to the WAL, applying it to local CRDT, and saving state.
    pub async fn mutate(
        &mut self,
        action: String,
        entity_type: String,
        entity_id: String,
        payload: String,
        system_time_ms: f64,
    ) -> Result<JsValue, JsValue> {
        self.ensure_loaded().await?;

        // Write the action to the WAL (generates UUID and new HLC timestamp)
        let timestamp = self.wal.write_action(
            action.clone(),
            entity_type,
            entity_id.clone(),
            payload.clone(),
            system_time_ms as u64,
        ).await.map_err(|err| JsValue::from_str(&format!("WalError: {:?}", err)))?;

        // Apply mutation to local CRDT map
        if action == "CREATE" || action == "UPDATE" {
            self.state.insert(entity_id, payload, timestamp.clone());
        } else if action == "DELETE" {
            self.state.remove(&entity_id, timestamp.clone());
        }

        // Save consolidated state
        let hlc = self.wal.hlc();
        let consolidated = ConsolidatedState {
            state: self.state.clone(),
            hlc_physical: hlc.physical,
            hlc_logical: hlc.logical,
        };
        
        let state_json = serde_json::to_string(&consolidated)
            .map_err(|err| JsValue::from_str(&format!("SerializationError: {:?}", err)))?;
        self.wal.storage().save_state(&state_json).await
            .map_err(|err| JsValue::from_str(&format!("StorageError: {:?}", err)))?;

        // Return generated timestamp as a JS object
        let ts_json = serde_json::to_string(&timestamp)
            .map_err(|err| JsValue::from_str(&format!("SerializationError: {:?}", err)))?;
        let js_val = js_sys::JSON::parse(&ts_json)
            .map_err(|err| JsValue::from_str(&format!("JSONParseError: {:?}", err)))?;
        
        Ok(js_val)
    }

    /// Generates a local SyncRequest containing the sender ID and computed Vector Clock.
    pub async fn get_pending_sync(&mut self) -> Result<JsValue, JsValue> {
        self.ensure_loaded().await?;
        
        let pending = self.wal.get_pending().await
            .map_err(|err| JsValue::from_str(&format!("WalError: {:?}", err)))?;
        
        // Compute the vector clock from active CRDT state and pending WAL logs
        let mut vector_clock = VectorClock::new();
        
        for entry in self.state.entries.values() {
            vector_clock.update(&entry.register.timestamp);
            if let Some(ref del_ts) = entry.deleted_at {
                vector_clock.update(del_ts);
            }
        }
        
        for entry in &pending {
            vector_clock.update(&entry.timestamp);
        }

        let request = SyncRequest {
            sender_id: self.client_id.clone(),
            vector_clock,
        };

        let request_json = serde_json::to_string(&request)
            .map_err(|err| JsValue::from_str(&format!("SerializationError: {:?}", err)))?;
        
        let js_val = js_sys::JSON::parse(&request_json)
            .map_err(|err| JsValue::from_str(&format!("JSONParseError: {:?}", err)))?;
            
        Ok(js_val)
    }

    /// Marks the specified log entries as synchronized.
    pub async fn mark_synced(&mut self, ids: JsValue) -> Result<(), JsValue> {
        let json_val = js_sys::JSON::stringify(&ids)
            .map_err(|err| JsValue::from_str(&format!("Failed to stringify ids: {:?}", err)))?;
        
        if json_val.is_null() || json_val.is_undefined() {
            return Err(JsValue::from_str("Invalid ids array"));
        }
        
        let json_str = json_val.as_string()
            .ok_or_else(|| JsValue::from_str("Failed to convert JSON to string"))?;
            
        let ids_vec: Vec<String> = serde_json::from_str(&json_str)
            .map_err(|err| JsValue::from_str(&format!("SerializationError: {:?}", err)))?;

        self.wal.mark_synced(&ids_vec).await
            .map_err(|err| JsValue::from_str(&format!("WalError: {:?}", err)))?;
            
        Ok(())
    }

    /// Receives a SyncResponse, applies incoming missing entries, merges HLC, and updates state.
    pub async fn receive_sync(&mut self, sync_response_json: String, system_time_ms: f64) -> Result<JsValue, JsValue> {
        self.ensure_loaded().await?;

        let response: SyncResponse = serde_json::from_str(&sync_response_json)
            .map_err(|err| JsValue::from_str(&format!("Failed to parse SyncResponse: {:?}", err)))?;

        for entry in &response.missing_entries {
            // Update local logical clock to maintain causality
            self.wal.hlc_mut().update(&entry.timestamp, system_time_ms as u64);

            // Apply incoming edits to the CRDT ORMap
            if entry.action == "CREATE" || entry.action == "UPDATE" {
                self.state.insert(entry.entity_id.clone(), entry.payload.clone(), entry.timestamp.clone());
            } else if entry.action == "DELETE" {
                self.state.remove(&entry.entity_id, entry.timestamp.clone());
            }

            // Store the remote entry locally as already synced (so we don't sync it back)
            let mut local_entry = entry.clone();
            local_entry.synced = true;
            self.wal.storage().append_wal_entry(&local_entry).await
                .map_err(|err| JsValue::from_str(&format!("StorageError in receive_sync: {:?}", err)))?;
        }

        // Save consolidated state
        let hlc = self.wal.hlc();
        let consolidated = ConsolidatedState {
            state: self.state.clone(),
            hlc_physical: hlc.physical,
            hlc_logical: hlc.logical,
        };

        let state_json = serde_json::to_string(&consolidated)
            .map_err(|err| JsValue::from_str(&format!("SerializationError: {:?}", err)))?;
        self.wal.storage().save_state(&state_json).await
            .map_err(|err| JsValue::from_str(&format!("StorageError: {:?}", err)))?;

        Ok(self.get_state())
    }

    /// Returns the active (non-deleted) state of the database as a JavaScript object.
    pub fn get_state(&self) -> JsValue {
        let mut active_state = std::collections::HashMap::new();
        for (k, entry) in &self.state.entries {
            if entry.deleted_at.is_none() {
                active_state.insert(k.clone(), entry.register.value.clone());
            }
        }
        
        if let Ok(json_str) = serde_json::to_string(&active_state) {
            if let Ok(js_val) = js_sys::JSON::parse(&json_str) {
                return js_val;
            }
        }
        
        JsValue::NULL
    }
}
