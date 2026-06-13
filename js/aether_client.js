import init, { AetherEngine } from "../pkg/aether_sync.js";
import { IndexedDBStorage } from "./indexeddb_storage.js";

/**
 * AetherClient - A unified client wrapper that integrates the WASM AetherEngine,
 * IndexedDB storage, network connectivity event handling, and a reactive subscription system.
 */
export class AetherClient {
  /**
   * @param {string} clientId Unique identifier for this client.
   * @param {string} serverUrl URL of the remote Aether sync server.
   */
  constructor(clientId, serverUrl = "http://localhost:8080") {
    this.clientId = clientId;
    this.serverUrl = serverUrl;
    
    // Instantiate database storage provider
    this.storage = new IndexedDBStorage();
    
    // Reactive subscribers
    this.listeners = new Set();
    
    // Connection and Sync control flags
    this.forceOffline = false;
    this.syncing = false;
    
    // Local reference to the AetherEngine WASM instance
    this.engine = null;
    
    // Cached state to prevent infinite render loops in useSyncExternalStore
    this.cachedState = {};

    // Network status listeners
    this._handleOnline = () => {
      this.notify();
      if (this.isOnline()) {
        this.triggerSync().catch(err => {
          console.error("AetherClient: Sync triggered by online event failed:", err);
        });
      }
    };

    this._handleOffline = () => {
      this.notify();
    };

    window.addEventListener("online", this._handleOnline);
    window.addEventListener("offline", this._handleOffline);
  }

  /**
   * Cleans up event listeners when the client is no longer needed.
   */
  destroy() {
    window.removeEventListener("online", this._handleOnline);
    window.removeEventListener("offline", this._handleOffline);
  }

  /**
   * Initializes the WASM engine, opens IndexedDB storage, recovers state,
   * and triggers the initial background synchronization.
   */
  async init() {
    // 1. Initialize the WASM module
    await init();
    
    // 2. Initialize the IndexedDB storage object stores
    await this.storage.init();
    
    // 3. Instantiate the WASM AetherEngine
    this.engine = new AetherEngine(this.clientId, this.storage);
    
    // 4. Force AetherEngine to load consolidated state by calling get_pending_sync
    await this.engine.get_pending_sync();
    
    // 5. Populate local state cache and notify listeners
    this.notify();
    
    // 6. Trigger initial background sync asynchronously if online
    if (this.isOnline()) {
      this.triggerSync().catch(err => {
        console.error("AetherClient: Initial background sync failed:", err);
      });
    }
  }

  /**
   * Subscribes a listener function to database state updates.
   * Compatible with React's useSyncExternalStore and Svelte's readable store contract.
   * 
   * @param {Function} listener Callback function receiving the current state.
   * @returns {Function} Cleanup function to unsubscribe the listener.
   */
  subscribe(listener) {
    this.listeners.add(listener);
    // Call immediately with current state for initialization
    listener(this.getState());
    return () => {
      this.listeners.delete(listener);
    };
  }

  /**
   * Updates the local state cache and notifies all reactive subscribers.
   */
  notify() {
    if (this.engine) {
      this.cachedState = this.engine.get_state() || {};
    }
    for (const listener of this.listeners) {
      try {
        listener(this.cachedState);
      } catch (err) {
        console.error("AetherClient: Error notifying listener:", err);
      }
    }
  }

  /**
   * Returns the current consolidated, active database state.
   * 
   * @returns {Object} Key-value mapping of entities in the database.
   */
  getState() {
    return this.cachedState;
  }

  /**
   * Evaluates if the client is currently capable of network sync.
   * Considers browser network state and simulated software kill switch.
   * 
   * @returns {boolean} True if online and simulated offline mode is inactive.
   */
  isOnline() {
    return navigator.onLine && !this.forceOffline;
  }

  /**
   * Executes a local mutation, writes to the WAL, updates local state,
   * notifies listeners, and schedules a background synchronization.
   * 
   * @param {string} action CREATE | UPDATE | DELETE
   * @param {string} entity_type Name of the collection/entity class.
   * @param {string} entity_id ID of the target entity.
   * @param {string} payload JSON string representing the entity fields.
   * @param {number} [system_time_ms] Optional custom system physical clock time.
   * @returns {Promise<Object>} HLC timestamp generated for the mutation.
   */
  async mutate(action, entity_type, entity_id, payload, system_time_ms = Date.now()) {
    if (!this.engine) {
      throw new Error("AetherClient has not been initialized. Call init() first.");
    }
    
    // Apply mutation using AetherEngine (updates WASM state and IndexedDB storage WAL/State)
    const timestamp = await this.engine.mutate(action, entity_type, entity_id, payload, system_time_ms);
    
    // Refresh local cache and notify UI subscribers
    this.notify();
    
    // Schedule background synchronization asynchronously
    if (this.isOnline()) {
      this.triggerSync().catch(err => {
        console.error("AetherClient: Background sync failed:", err);
      });
    }
    
    return timestamp;
  }

  /**
   * Triggers a background sync operation with the remote server.
   * Merges incoming remote state via CRDT logic and updates database storage.
   * 
   * @returns {Promise<void>} Resolves when synchronization finishes.
   */
  async triggerSync() {
    if (this.syncing || !this.isOnline()) {
      return;
    }

    this.syncing = true;
    this.notify();

    try {
      // 1. Get pending sync metadata from engine (sender ID + local vector clock)
      const syncRequest = await this.engine.get_pending_sync();

      // 2. Fetch pending (synced = false) WAL entries from storage
      const pendingEntries = await this.storage.get_pending_wal_entries();

      // 3. Construct the sync payload
      const payload = {
        sender_id: syncRequest.sender_id,
        vector_clock: syncRequest.vector_clock,
        new_entries: pendingEntries,
        system_time_ms: Date.now()
      };

      // 4. Perform POST to server sync endpoint
      const res = await fetch(`${this.serverUrl}/api/sync`, {
        method: "POST",
        headers: {
          "Content-Type": "application/json"
        },
        body: JSON.stringify(payload)
      });

      if (!res.ok) {
        throw new Error(`Server returned status ${res.status}: ${await res.text()}`);
      }

      // SyncResponse structure: { sender_id, vector_clock, missing_entries }
      const response = await res.json();

      // 5. Apply incoming missing entries into WASM engine and local storage
      await this.engine.receive_sync(JSON.stringify(response), Date.now());

      // 6. Extract missing remote entry IDs and mark them as synced in the storage
      const remoteIds = response.missing_entries.map(e => e.id);
      if (remoteIds.length > 0) {
        await this.engine.mark_synced(remoteIds);
      }

      // 7. Mark our own local pending entries as successfully synchronized
      const localPendingIds = pendingEntries.map(e => e.id);
      if (localPendingIds.length > 0) {
        await this.engine.mark_synced(localPendingIds);
      }

      // 8. Re-evaluate local state and notify subscribers
      this.notify();
    } catch (err) {
      console.error("AetherClient: Sync failed:", err);
      throw err;
    } finally {
      this.syncing = false;
      this.notify();
    }
  }
}
