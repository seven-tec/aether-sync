# Aether-Sync: Local-First Synchronization Engine 🔄

Aether-Sync es un motor de consistencia eventual y sincronización local-first escrito en Rust y diseñado para ser compilado a WebAssembly (WASM). Provee garantías de cero pérdida de datos mediante un Write-Ahead Log (WAL) local duradero y reconciliación determinista de conflictos en red usando Hybrid Logical Clocks (HLC) y tipos de datos libres de conflictos (CRDTs).

---

## 🏗️ Arquitectura del Sistema

El core de Rust está diseñado bajo el principio de **Arquitectura Limpia**, manteniéndose 100% puro y desacoplado de las APIs específicas del navegador (como el I/O de IndexedDB) mediante inyección de dependencias.

```mermaid
graph TD
    JS[Frontend JS / Svelte / React] -->|1. Mutación| AE[AetherEngine WASM]
    AE -->|2. Escribe acción| WAL[Write-Ahead Log]
    WAL -->|3. Persistencia física| JSP[JsStorageProvider]
    JSP -->|4. Callback / Promesa| IDB[(IndexedDB / Host Storage)]
    AE -->|5. Inserta / Remueve| ORMap[CRDT: ORMap]
```

### Componentes Clave

1.  **Hybrid Logical Clock (HLC) (`hlc.rs`):**
    Combina el tiempo del reloj del sistema físico con contadores lógicos de Lamport. Garantiza un orden temporal monótono e incremental en las actualizaciones, protegiendo al motor de inconsistencias causadas por manipulación horaria del usuario o clock drift entre dispositivos.
2.  **Write-Ahead Log (WAL) (`wal.rs`):**
    Captura de forma inmutable cada mutación del cliente local antes de impactar el estado del negocio. Cada entrada se indexa con el HLC correspondiente y un UUID v4.
3.  **Storage Abstraction (`storage.rs`):**
    Un trait `StorageProvider` que expone métodos asíncronos (`async fn`). El cliente Web implementa este trait en JavaScript/TypeScript y lo inyecta al motor al inicializarlo.
4.  **Conflict-Free Replicated Data Types (CRDTs) (`crdt.rs`):**
    *   `LWWRegister<T>`: Registro Last-Write-Wins que converge determinísticamente usando el HLC.
    *   `ORMap<K, V>`: Observed-Remove Map para colecciones de datos, implementando borrado causal mediante tombstones.
    *   **Pruning Físico:** Lógica para barrer físicamente tombstones locales cuyo TTL haya expirado (ej. 30 días), previniendo problemas de fuga de memoria.
5.  **Sync Protocol (`protocol.rs`):**
    Implementa `VectorClock` para almacenar el último timestamp HLC procesado por cada nodo. Permite realizar sincronizaciones delta ultra-eficientes (enviando únicamente las entradas de log que le faltan al destinatario).
6.  **JS/WASM Bindings (`js_bindings.rs`):**
    La fachada asíncrona expuesta mediante `wasm-bindgen`. Implementa lazy-loading del estado consolidado para sortear las limitaciones de constructores asíncronos en JS.

---

## 🚀 Integración en el Frontend

Para integrar `Aether-Sync` en un entorno JS/TS (como Svelte 5 o React 19):

### 1. Implementar el Storage en JS
El objeto que inyectes desde JS debe cumplir con la interfaz del Trait de Rust:

```javascript
const myStorage = {
  // Guarda una entrada de log en la base local (IndexedDB)
  append_wal_entry: async (entry) => {
    // Implementación usando IndexedDB, OPFS o localStorage
  },
  
  // Retorna todas las entradas del WAL donde synced sea false
  get_pending_wal_entries: async () => {
    // Retorna array de objetos entry
  },
  
  // Marca múltiples IDs de log como sincronizados en local
  mark_wal_entries_synced: async (ids) => {
    // Actualiza flag synced = true en IndexedDB
  },
  
  // Guarda el estado consolidado de la base de datos en formato JSON string
  save_state: async (state_json) => {
    // Guarda el JSON del estado
  },
  
  // Carga el estado consolidado previo si existe
  load_state: async () => {
    // Retorna string o null
  }
};
```

### 2. Inicializar el Motor
Instanciá el motor pasando tu identificador de cliente único y la implementación del storage:

```javascript
import init, { AetherEngine } from "./pkg/aether_sync.js";

async function start() {
  await init();
  
  const clientId = "client-node-abc";
  const engine = new AetherEngine(clientId, myStorage);
  
  // 1. Escribir una mutación local
  const timestamp = await engine.mutate(
    "CREATE",
    "Project",
    "proj-1",
    JSON.stringify({ name: "Aether Engine Core" }),
    Date.now()
  );
  
  // 2. Obtener el estado actual reactivo
  const state = engine.get_state();
  console.log("DB State:", state);
}
```

---

## 🛠️ Desarrollo y Verificación

### Correr la Suite de Tests
Para verificar el comportamiento convergente y del reloj lógico:
```bash
cargo test
```

### Compilar para WebAssembly
```bash
wasm-pack build --target web
```
