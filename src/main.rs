use axum::{
    extract::State,
    response::{
        sse::{Event, KeepAlive, Sse},
        IntoResponse,
    },
    routing::{get, post},
    Json, Router,
};
use futures::stream::{self, Stream};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{convert::Infallible, sync::Arc, time::Duration};
use tokio::sync::broadcast;
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::StreamExt;
use tower_http::cors::{Any, CorsLayer};
use tracing::{info, warn};
use uuid::Uuid;

// ─── JSON-RPC Types ────────────────────────────────────────────────────────────

#[derive(Debug, Deserialize, Serialize, Clone)]
struct JsonRpcRequest {
    jsonrpc: String,
    id: Option<Value>,
    method: String,
    #[serde(default)]
    params: Value,
}

#[derive(Debug, Serialize, Clone)]
struct JsonRpcResponse {
    jsonrpc: String,
    id: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<JsonRpcError>,
}

#[derive(Debug, Serialize, Clone)]
struct JsonRpcError {
    code: i32,
    message: String,
}

impl JsonRpcResponse {
    fn ok(id: Option<Value>, result: Value) -> Self {
        Self {
            jsonrpc: "2.0".into(),
            id,
            result: Some(result),
            error: None,
        }
    }

    fn err(id: Option<Value>, code: i32, message: impl Into<String>) -> Self {
        Self {
            jsonrpc: "2.0".into(),
            id,
            result: None,
            error: Some(JsonRpcError {
                code,
                message: message.into(),
            }),
        }
    }
}

// ─── App State ─────────────────────────────────────────────────────────────────

#[derive(Clone)]
struct AppState {
    tx: broadcast::Sender<String>,
}

// ─── MCP Handlers ──────────────────────────────────────────────────────────────

/// SSE endpoint — clients connect here to receive server messages
async fn sse_handler(
    State(state): State<Arc<AppState>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let session_id = Uuid::new_v4().to_string();
    let messages_url = format!("/messages?session_id={}", session_id);

    info!("New SSE client connected: {}", session_id);

    let rx = state.tx.subscribe();
    let broadcast_stream = BroadcastStream::new(rx).filter_map(|msg: Result<String, _>| {
        msg.ok().map(|data| Ok(Event::default().event("message").data(data)))
    });

    // Send the endpoint URL as first event so client knows where to POST
    let endpoint_event = stream::once(async move {
        Ok(Event::default()
            .event("endpoint")
            .data(messages_url))
    });

    let combined = endpoint_event.chain(broadcast_stream);

    Sse::new(combined).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("keep-alive"),
    )
}

/// POST endpoint — clients send JSON-RPC requests here
async fn messages_handler(
    State(state): State<Arc<AppState>>,
    Json(req): Json<JsonRpcRequest>,
) -> impl IntoResponse {
    info!("Received method: {}", req.method);

    let response = handle_mcp_method(req).await;
    let json_str = serde_json::to_string(&response).unwrap();

    // Broadcast response to all SSE listeners
    let _ = state.tx.send(json_str.clone());

    Json(response)
}

/// Route MCP methods to their handlers
async fn handle_mcp_method(req: JsonRpcRequest) -> JsonRpcResponse {
    match req.method.as_str() {
        // ── Handshake ──────────────────────────────────────────────────────────
        "initialize" => JsonRpcResponse::ok(
            req.id,
            json!({
                "protocolVersion": "2024-11-05",
                "capabilities": {
                    "tools": {}
                },
                "serverInfo": {
                    "name": "mcp-file-server",
                    "version": "0.1.0"
                }
            }),
        ),

        "notifications/initialized" => JsonRpcResponse::ok(req.id, json!({})),

        // ── Tool Discovery ─────────────────────────────────────────────────────
        "tools/list" => JsonRpcResponse::ok(
            req.id,
            json!({
                "tools": [
                    {
                        "name": "read_file",
                        "description": "Read the content of a file at the given path and return it as text.",
                        "inputSchema": {
                            "type": "object",
                            "properties": {
                                "path": {
                                    "type": "string",
                                    "description": "Absolute or relative path to the file to read"
                                },
                                "encoding": {
                                    "type": "string",
                                    "description": "File encoding (default: utf-8)",
                                    "enum": ["utf-8", "ascii"],
                                    "default": "utf-8"
                                }
                            },
                            "required": ["path"]
                        }
                    },
                    {
                        "name": "list_directory",
                        "description": "List all files and folders in a directory.",
                        "inputSchema": {
                            "type": "object",
                            "properties": {
                                "path": {
                                    "type": "string",
                                    "description": "Path to the directory to list"
                                }
                            },
                            "required": ["path"]
                        }
                    },
                    {
                        "name": "file_info",
                        "description": "Get metadata about a file (size, modified time, type).",
                        "inputSchema": {
                            "type": "object",
                            "properties": {
                                "path": {
                                    "type": "string",
                                    "description": "Path to the file"
                                }
                            },
                            "required": ["path"]
                        }
                    }
                ]
            }),
        ),

        // ── Tool Execution ─────────────────────────────────────────────────────
        "tools/call" => {
            let tool_name = req.params["name"].as_str().unwrap_or("").to_string();
            let args = req.params["arguments"].clone();

            match tool_name.as_str() {
                "read_file" => handle_read_file(req.id, args).await,
                "list_directory" => handle_list_directory(req.id, args).await,
                "file_info" => handle_file_info(req.id, args).await,
                _ => JsonRpcResponse::err(req.id, -32601, format!("Unknown tool: {}", tool_name)),
            }
        }

        // ── Ping ───────────────────────────────────────────────────────────────
        "ping" => JsonRpcResponse::ok(req.id, json!({})),

        _ => {
            warn!("Unknown method: {}", req.method);
            JsonRpcResponse::err(req.id, -32601, format!("Method not found: {}", req.method))
        }
    }
}

// ─── Tool: read_file ───────────────────────────────────────────────────────────

async fn handle_read_file(id: Option<Value>, args: Value) -> JsonRpcResponse {
    let path = match args["path"].as_str() {
        Some(p) => p.to_string(),
        None => return JsonRpcResponse::err(id, -32602, "Missing required parameter: path"),
    };

    info!("Reading file: {}", path);

    match tokio::fs::read_to_string(&path).await {
        Ok(content) => {
            let size = content.len();
            JsonRpcResponse::ok(
                id,
                json!({
                    "content": [
                        {
                            "type": "text",
                            "text": format!(
                                "File: {}\nSize: {} bytes\n\n---\n\n{}",
                                path, size, content
                            )
                        }
                    ]
                }),
            )
        }
        Err(e) => JsonRpcResponse::err(id, -32603, format!("Failed to read file '{}': {}", path, e)),
    }
}

// ─── Tool: list_directory ──────────────────────────────────────────────────────

async fn handle_list_directory(id: Option<Value>, args: Value) -> JsonRpcResponse {
    let path = match args["path"].as_str() {
        Some(p) => p.to_string(),
        None => return JsonRpcResponse::err(id, -32602, "Missing required parameter: path"),
    };

    info!("Listing directory: {}", path);

    let mut entries_list = Vec::new();

    let mut dir = match tokio::fs::read_dir(&path).await {
        Ok(d) => d,
        Err(e) => {
            return JsonRpcResponse::err(
                id,
                -32603,
                format!("Failed to read directory '{}': {}", path, e),
            )
        }
    };

    while let Ok(Some(entry)) = dir.next_entry().await {
        let name = entry.file_name().to_string_lossy().to_string();
        let is_dir = entry
            .file_type()
            .await
            .map(|ft| ft.is_dir())
            .unwrap_or(false);

        entries_list.push(json!({
            "name": name,
            "type": if is_dir { "directory" } else { "file" },
            "path": format!("{}/{}", path.trim_end_matches('/'), name)
        }));
    }

    entries_list.sort_by(|a, b| {
        let a_type = a["type"].as_str().unwrap_or("");
        let b_type = b["type"].as_str().unwrap_or("");
        b_type.cmp(a_type).then(
            a["name"]
                .as_str()
                .unwrap_or("")
                .cmp(b["name"].as_str().unwrap_or("")),
        )
    });

    let summary = entries_list
        .iter()
        .map(|e| {
            let icon = if e["type"] == "directory" { "📁" } else { "📄" };
            format!("{} {}", icon, e["name"].as_str().unwrap_or(""))
        })
        .collect::<Vec<_>>()
        .join("\n");

    JsonRpcResponse::ok(
        id,
        json!({
            "content": [
                {
                    "type": "text",
                    "text": format!(
                        "Directory: {}\n{} item(s)\n\n{}",
                        path,
                        entries_list.len(),
                        summary
                    )
                }
            ],
            "entries": entries_list
        }),
    )
}

// ─── Tool: file_info ───────────────────────────────────────────────────────────

async fn handle_file_info(id: Option<Value>, args: Value) -> JsonRpcResponse {
    let path = match args["path"].as_str() {
        Some(p) => p.to_string(),
        None => return JsonRpcResponse::err(id, -32602, "Missing required parameter: path"),
    };

    match tokio::fs::metadata(&path).await {
        Ok(meta) => {
            let size = meta.len();
            let is_dir = meta.is_dir();
            let is_file = meta.is_file();
            let readonly = meta.permissions().readonly();

            let modified = meta
                .modified()
                .ok()
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .map(|d| d.as_secs().to_string())
                .unwrap_or_else(|| "unknown".to_string());

            JsonRpcResponse::ok(
                id,
                json!({
                    "content": [
                        {
                            "type": "text",
                            "text": format!(
                                "Path:      {}\nType:      {}\nSize:      {} bytes\nReadonly:  {}\nModified:  {} (unix timestamp)",
                                path,
                                if is_dir { "directory" } else if is_file { "file" } else { "other" },
                                size,
                                readonly,
                                modified
                            )
                        }
                    ]
                }),
            )
        }
        Err(e) => {
            JsonRpcResponse::err(id, -32603, format!("Failed to get metadata for '{}': {}", path, e))
        }
    }
}

// ─── Health Check ──────────────────────────────────────────────────────────────

async fn health_handler() -> impl IntoResponse {
    Json(json!({
        "status": "ok",
        "server": "mcp-file-server",
        "version": "0.1.0",
        "transport": "HTTP+SSE"
    }))
}

// ─── Main ──────────────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_target(false)
        .compact()
        .init();

    let (tx, _rx) = broadcast::channel::<String>(100);
    let state = Arc::new(AppState { tx });

    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any);

    let app = Router::new()
        .route("/health", get(health_handler))
        .route("/sse", get(sse_handler))
        .route("/messages", post(messages_handler))
        .layer(cors)
        .with_state(state);

    let addr = "0.0.0.0:3000";
    info!("🦀 MCP File Server running on http://{}", addr);
    info!("   SSE endpoint:      http://{}/sse", addr);
    info!("   Messages endpoint: http://{}/messages", addr);
    info!("   Health check:      http://{}/health", addr);

    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    axum::serve(listener, app).await.unwrap();
}
