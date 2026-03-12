# MCP File Server (Rust)

A Model Context Protocol (MCP) server built in Rust using HTTP + SSE transport.
Exposes tools to read files, list directories, and get file metadata.

---

## 🛠️ Tools Exposed

| Tool | Description |
|---|---|
| `read_file` | Reads a file and returns its text content |
| `list_directory` | Lists all files and folders in a directory |
| `file_info` | Returns metadata (size, type, modified time) |

---

## 🚀 Setup & Run

### Prerequisites
- [Rust](https://rustup.rs/) (1.75+)

### Steps

```bash
# 1. Clone / enter the project
cd mcp-file-server

# 2. Build
cargo build --release

# 3. Run
cargo run --release
```

Server starts at: `http://localhost:3000`

---

## 📡 Endpoints

| Endpoint | Method | Description |
|---|---|---|
| `/health` | GET | Health check |
| `/sse` | GET | SSE stream — connect here first |
| `/messages` | POST | Send JSON-RPC requests here |

---

## 🔌 MCP Protocol Flow

```
Client                        Server
  |                              |
  |-- GET /sse ----------------> |   (open SSE connection)
  |<-- event: endpoint --------- |   (server sends POST URL)
  |                              |
  |-- POST /messages ----------> |   (send initialize)
  |<-- SSE message ------------- |   (receive response)
  |                              |
  |-- POST /messages ----------> |   (tools/list)
  |<-- SSE message ------------- |   (list of tools)
  |                              |
  |-- POST /messages ----------> |   (tools/call: read_file)
  |<-- SSE message ------------- |   (file content)
```

---

## 📨 Example Requests

### Initialize
```json
POST /messages
{
  "jsonrpc": "2.0",
  "id": 1,
  "method": "initialize",
  "params": {
    "protocolVersion": "2024-11-05",
    "clientInfo": { "name": "my-client", "version": "1.0" }
  }
}
```

### List Tools
```json
POST /messages
{
  "jsonrpc": "2.0",
  "id": 2,
  "method": "tools/list",
  "params": {}
}
```

### Read a File
```json
POST /messages
{
  "jsonrpc": "2.0",
  "id": 3,
  "method": "tools/call",
  "params": {
    "name": "read_file",
    "arguments": {
      "path": "/etc/hostname"
    }
  }
}
```

### List a Directory
```json
POST /messages
{
  "jsonrpc": "2.0",
  "id": 4,
  "method": "tools/call",
  "params": {
    "name": "list_directory",
    "arguments": {
      "path": "/home"
    }
  }
}
```

### Get File Info
```json
POST /messages
{
  "jsonrpc": "2.0",
  "id": 5,
  "method": "tools/call",
  "params": {
    "name": "file_info",
    "arguments": {
      "path": "/etc/hostname"
    }
  }
}
```

---

## 🏗️ Project Structure

```
mcp-file-server/
├── Cargo.toml          # Dependencies
├── src/
│   └── main.rs         # All server logic
└── README.md
```

---

## 🔧 Dependencies

| Crate | Purpose |
|---|---|
| `axum` | HTTP server + routing |
| `tokio` | Async runtime |
| `serde_json` | JSON handling |
| `tower-http` | CORS middleware |
| `tokio-stream` | SSE broadcast stream |
| `uuid` | Session IDs |
| `tracing` | Structured logging |
