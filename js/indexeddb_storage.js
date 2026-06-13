/**
 * IndexedDBStorage - A clean, Promise-based native IndexedDB storage wrapper
 * for Aether-Sync. Handles the write-ahead log (WAL) and consolidated state database.
 * 
 * Implements the storage provider interface expected by the WASM AetherEngine.
 */
export class IndexedDBStorage {
  constructor() {
    this.dbName = "aether_sync_db";
    this.dbVersion = 1;
    this.db = null;
  }

  /**
   * Initializes the IndexedDB database.
   * Creates the "wal" store (keyPath: "id" with index on "synced")
   * and the "state" store (key-value store for consolidated state).
   * 
   * @returns {Promise<IDBDatabase>} Resolves with the IDBDatabase instance.
   */
  async init() {
    if (this.db) return this.db;

    return new Promise((resolve, reject) => {
      const request = indexedDB.open(this.dbName, this.dbVersion);

      request.onupgradeneeded = (event) => {
        const db = event.target.result;

        // WAL Object Store
        if (!db.objectStoreNames.contains("wal")) {
          const walStore = db.createObjectStore("wal", { keyPath: "id" });
          walStore.createIndex("synced", "synced", { unique: false });
        }

        // Consolidated State Object Store
        if (!db.objectStoreNames.contains("state")) {
          db.createObjectStore("state");
        }
      };

      request.onsuccess = (event) => {
        this.db = event.target.result;
        resolve(this.db);
      };

      request.onerror = (event) => {
        reject(new Error(`Failed to open IndexedDB: ${event.target.error?.message || event.target.error}`));
      };
    });
  }

  /**
   * Appends a single WAL entry to the "wal" store.
   * Stored with synced mapped to 0/1 to support environments without boolean index key support.
   * 
   * @param {Object} entry The WAL log entry.
   * @returns {Promise<void>}
   */
  async append_wal_entry(entry) {
    const db = await this.init();
    const dbEntry = {
      ...entry,
      synced: entry.synced ? 1 : 0
    };
    return new Promise((resolve, reject) => {
      const transaction = db.transaction(["wal"], "readwrite");
      const store = transaction.objectStore("wal");
      const request = store.put(dbEntry);

      transaction.oncomplete = () => resolve();
      transaction.onerror = (event) => {
        reject(new Error(`Transaction failed: ${event.target.error?.message || event.target.error}`));
      };
      request.onerror = (event) => {
        reject(new Error(`Failed to append WAL entry: ${event.target.error?.message || event.target.error}`));
      };
    });
  }

  /**
   * Retrieves all pending (synced === false) entries in the WAL.
   * 
   * @returns {Promise<Array<Object>>} Resolves with an array of pending WAL entries.
   */
  async get_pending_wal_entries() {
    const db = await this.init();
    return new Promise((resolve, reject) => {
      const transaction = db.transaction(["wal"], "readonly");
      const store = transaction.objectStore("wal");
      const index = store.index("synced");
      
      // Query the index where synced is 0 (representing false)
      const request = index.getAll(IDBKeyRange.only(0));

      request.onsuccess = () => {
        const results = request.result || [];
        const mapped = results.map(entry => ({
          ...entry,
          synced: false
        }));
        resolve(mapped);
      };

      request.onerror = (event) => {
        reject(new Error(`Failed to fetch pending WAL entries: ${event.target.error?.message || event.target.error}`));
      };

      transaction.onerror = (event) => {
        reject(new Error(`Transaction failed: ${event.target.error?.message || event.target.error}`));
      };
    });
  }

  /**
   * Marks the specified WAL entries as synchronized (synced = true).
   * 
   * @param {Array<string>} ids Array of WAL entry IDs to mark as synced.
   * @returns {Promise<void>}
   */
  async mark_wal_entries_synced(ids) {
    if (!ids || ids.length === 0) return;
    const db = await this.init();

    return new Promise((resolve, reject) => {
      const transaction = db.transaction(["wal"], "readwrite");
      const store = transaction.objectStore("wal");

      let errorOccurred = false;
      const handleError = (err) => {
        if (!errorOccurred) {
          errorOccurred = true;
          reject(new Error(`Failed to mark entries as synced: ${err.message || err}`));
        }
      };

      transaction.oncomplete = () => {
        if (!errorOccurred) resolve();
      };

      transaction.onerror = (event) => {
        handleError(event.target.error);
      };

      for (const id of ids) {
        const getRequest = store.get(id);

        getRequest.onsuccess = () => {
          const entry = getRequest.result;
          if (entry) {
            entry.synced = 1; // stored as 1 (representing true)
            const putRequest = store.put(entry);
            putRequest.onerror = (event) => handleError(event.target.error);
          }
        };

        getRequest.onerror = (event) => handleError(event.target.error);
      }
    });
  }

  /**
   * Saves the consolidated database state in the "state" store.
   * 
   * @param {string} state_json The consolidated state serialized as a JSON string.
   * @returns {Promise<void>}
   */
  async save_state(state_json) {
    const db = await this.init();
    return new Promise((resolve, reject) => {
      const transaction = db.transaction(["state"], "readwrite");
      const store = transaction.objectStore("state");
      const request = store.put(state_json, "consolidated_state");

      transaction.oncomplete = () => resolve();
      transaction.onerror = (event) => {
        reject(new Error(`Transaction failed: ${event.target.error?.message || event.target.error}`));
      };
      request.onerror = (event) => {
        reject(new Error(`Failed to save state: ${event.target.error?.message || event.target.error}`));
      };
    });
  }

  /**
   * Loads the consolidated database state from the "state" store.
   * 
   * @returns {Promise<string|null>} Resolves with the saved JSON string, or null if it doesn't exist.
   */
  async load_state() {
    const db = await this.init();
    return new Promise((resolve, reject) => {
      const transaction = db.transaction(["state"], "readonly");
      const store = transaction.objectStore("state");
      const request = store.get("consolidated_state");

      request.onsuccess = () => {
        resolve(request.result !== undefined ? request.result : null);
      };

      request.onerror = (event) => {
        reject(new Error(`Failed to load state: ${event.target.error?.message || event.target.error}`));
      };

      transaction.onerror = (event) => {
        reject(new Error(`Transaction failed: ${event.target.error?.message || event.target.error}`));
      };
    });
  }

  /**
   * Helper method to fetch all entries in the WAL store (useful for UI diagnostics).
   * 
   * @returns {Promise<Array<Object>>} Resolves with all WAL entries.
   */
  async get_all_wal_entries() {
    const db = await this.init();
    return new Promise((resolve, reject) => {
      const transaction = db.transaction(["wal"], "readonly");
      const store = transaction.objectStore("wal");
      const request = store.getAll();

      request.onsuccess = () => {
        const results = request.result || [];
        const mapped = results.map(entry => ({
          ...entry,
          synced: entry.synced === 1
        }));
        resolve(mapped);
      };

      request.onerror = (event) => {
        reject(new Error(`Failed to fetch all WAL entries: ${event.target.error?.message || event.target.error}`));
      };
    });
  }

  /**
   * Helper method to clear both object stores (useful for reset buttons in testing/simulations).
   * 
   * @returns {Promise<void>}
   */
  async clear_all() {
    const db = await this.init();
    return new Promise((resolve, reject) => {
      const transaction = db.transaction(["wal", "state"], "readwrite");
      
      transaction.objectStore("wal").clear();
      transaction.objectStore("state").clear();

      transaction.oncomplete = () => resolve();
      transaction.onerror = (event) => {
        reject(new Error(`Failed to clear storage: ${event.target.error?.message || event.target.error}`));
      };
    });
  }
}
