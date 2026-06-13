use std::sync::Arc;
use tokio::sync::RwLock;
use axum::{
    routing::{get, post},
    Router,
    extract::State,
    Json,
    http::HeaderValue,
};
use tower_http::cors::{Any, CorsLayer};
use aether_sync::{
    crdt::ORMap,
    hlc::HLC,
    protocol::{VectorClock, SyncResponse},
    wal::LogEntry,
};

struct ServerState {
    hlc: HLC,
    wal: Vec<LogEntry>,
    db: ORMap<String, String>,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct SerializedServerState {
    hlc_physical: u64,
    hlc_logical: u32,
    wal: Vec<LogEntry>,
    db: ORMap<String, String>,
}

fn save_state_atomic(state: &ServerState) -> Result<(), std::io::Error> {
    let serialized = SerializedServerState {
        hlc_physical: state.hlc.physical,
        hlc_logical: state.hlc.logical,
        wal: state.wal.clone(),
        db: state.db.clone(),
    };
    let json = serde_json::to_string(&serialized)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))?;
    
    std::fs::write("server_state.json.tmp", json)?;
    std::fs::rename("server_state.json.tmp", "server_state.json")?;
    Ok(())
}

#[derive(serde::Deserialize)]
struct SyncPayload {
    sender_id: String,
    vector_clock: VectorClock,
    new_entries: Vec<LogEntry>,
    system_time_ms: u64,
}

async fn sync_handler(
    State(state_lock): State<Arc<RwLock<ServerState>>>,
    Json(payload): Json<SyncPayload>,
) -> Json<SyncResponse> {
    let mut state = state_lock.write().await;

    // Iterate over incoming entries and apply them to local state.
    for entry in &payload.new_entries {
        // Update server HLC causality.
        state.hlc.update(&entry.timestamp, payload.system_time_ms);

        // Apply mutation to server CRDT.
        if entry.action == "CREATE" || entry.action == "UPDATE" {
            state.db.insert(entry.entity_id.clone(), entry.payload.clone(), entry.timestamp.clone());
        } else if entry.action == "DELETE" {
            state.db.remove(&entry.entity_id, entry.timestamp.clone());
        }

        // De-duplicate and append to server WAL logs.
        if !state.wal.iter().any(|e| e.id == entry.id) {
            state.wal.push(entry.clone());
        }
    }

    // Filter server's WAL for entries the client is missing.
    let missing_entries: Vec<LogEntry> = state
        .wal
        .iter()
        .filter(|entry| !payload.vector_clock.contains(&entry.timestamp))
        .cloned()
        .collect();

    // Recompute the server's Vector Clock representing all local and incoming entries.
    let mut server_vc = VectorClock::new();
    for entry in &state.wal {
        server_vc.update(&entry.timestamp);
    }

    if let Err(err) = save_state_atomic(&state) {
        eprintln!("Failed to save state atomically: {}", err);
    }

    Json(SyncResponse {
        sender_id: "server".to_string(),
        vector_clock: server_vc,
        missing_entries,
    })
}

async fn state_handler(
    State(state_lock): State<Arc<RwLock<ServerState>>>,
) -> Json<std::collections::HashMap<String, String>> {
    let state = state_lock.read().await;
    let mut active_state = std::collections::HashMap::new();
    for (k, entry) in &state.db.entries {
        if entry.deleted_at.is_none() {
            active_state.insert(k.clone(), entry.register.value.clone());
        }
    }
    Json(active_state)
}

async fn reset_handler(
    State(state_lock): State<Arc<RwLock<ServerState>>>,
) -> &'static str {
    let mut state = state_lock.write().await;
    state.wal.clear();
    state.db.entries.clear();
    state.hlc = HLC::new("server".to_string());
    
    let _ = std::fs::remove_file("server_state.json");
    let _ = std::fs::remove_file("server_state.json.tmp");
    
    "State reset successfully"
}

#[tokio::main]
async fn main() {
    let initial_state = if std::path::Path::new("server_state.json").exists() {
        match std::fs::read_to_string("server_state.json") {
            Ok(content) => match serde_json::from_str::<SerializedServerState>(&content) {
                Ok(serialized) => {
                    let mut hlc = HLC::new("server".to_string());
                    hlc.physical = serialized.hlc_physical;
                    hlc.logical = serialized.hlc_logical;
                    ServerState {
                        hlc,
                        wal: serialized.wal,
                        db: serialized.db,
                    }
                }
                Err(err) => {
                    eprintln!("Error parsing server_state.json: {}. Falling back to default empty state.", err);
                    ServerState {
                        hlc: HLC::new("server".to_string()),
                        wal: Vec::new(),
                        db: ORMap::new(),
                    }
                }
            }
            Err(err) => {
                eprintln!("Error reading server_state.json: {}. Falling back to default empty state.", err);
                ServerState {
                    hlc: HLC::new("server".to_string()),
                    wal: Vec::new(),
                    db: ORMap::new(),
                }
            }
        }
    } else {
        ServerState {
            hlc: HLC::new("server".to_string()),
            wal: Vec::new(),
            db: ORMap::new(),
        }
    };

    let state = Arc::new(RwLock::new(initial_state));

    let allowed_origin_str = std::env::var("ALLOWED_ORIGIN")
        .unwrap_or_else(|_| "http://localhost:8000".to_string());

    let allowed_origin = allowed_origin_str
        .parse::<HeaderValue>()
        .unwrap_or_else(|_| HeaderValue::from_static("http://localhost:8000"));

    let cors = CorsLayer::new()
        .allow_origin(allowed_origin)
        .allow_headers(Any)
        .allow_methods(Any);

    let app = Router::new()
        .route("/api/sync", post(sync_handler))
        .route("/api/state", get(state_handler))
        .route("/api/reset", post(reset_handler))
        .layer(cors)
        .with_state(state);

    let addr = "0.0.0.0:8080";
    println!("Server running on http://{}", addr);
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    axum::serve(listener, app).await.unwrap();
}
