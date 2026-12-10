//! End-to-end mock-MCP SSE integration tests for `affinity` (zero external network / never touches ~/Desktop).

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};

const BIN: &str = env!("CARGO_BIN_EXE_affinity");
static TEST_SEQ: AtomicU64 = AtomicU64::new(1);

struct TempSandbox {
    root: PathBuf,
    stage_root: PathBuf,
}

impl TempSandbox {
    fn new(name: &str) -> Self {
        let id = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
        let root = std::env::temp_dir().join(format!("affinity-itest-{}-{name}-{id}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let stage_root = root.join("desktop_stage");
        std::fs::create_dir_all(&stage_root).unwrap();
        Self { root, stage_root }
    }

    fn write(&self, rel: &str, bytes: &[u8]) -> PathBuf {
        let p = self.root.join(rel);
        if let Some(parent) = p.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&p, bytes).unwrap();
        p
    }

    fn assert_stage_clean(&self) {
        let entries: Vec<_> = std::fs::read_dir(&self.stage_root)
            .unwrap()
            .filter_map(Result::ok)
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        assert!(entries.is_empty(), "StageDir leaked leftover entries: {entries:?}");
    }
}

impl Drop for TempSandbox {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

#[derive(Clone, Default)]
struct MockConfig {
    chunked_sse: bool,
    force_error: Option<String>,
    missing_layer_in_template: bool,
    jpeg_b64: String,
    custom_endpoint: Option<String>,
    force_non_error_text: Option<String>,
}

#[derive(Default)]
struct MockLog {
    methods: Vec<String>,
    tool_calls: Vec<(String, Value)>,
    scripts: Vec<String>,
    protocol_version: Option<String>,
    library: HashMap<String, String>,
    closed_uuids: Vec<String>,
}

struct MockMcpServer {
    url: String,
    log: Arc<Mutex<MockLog>>,
    stop: Arc<AtomicBool>,
    addr: std::net::SocketAddr,
}

struct MockSnapshot {
    tool_calls: Vec<(String, Value)>,
    scripts: Vec<String>,
    protocol_version: Option<String>,
    closed_uuids: Vec<String>,
}

impl MockMcpServer {
    fn start(mut cfg: MockConfig) -> Self {
        if cfg.jpeg_b64.is_empty() {
            // Minimal valid JPEG header bytes: FF D8 FF E0 00 10 4A 46 49 46 00 01 FF D9
            cfg.jpeg_b64 = "/9j/4AAQSkZJRgAB/9k=".to_string();
        }
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let url = format!("http://127.0.0.1:{}", addr.port());
        let log = Arc::new(Mutex::new(MockLog::default()));
        {
            let mut l = log.lock().unwrap();
            l.library.insert("AutoClean".into(), "console.log('clean');".into());
        }
        let stop = Arc::new(AtomicBool::new(false));
        let sse_clients: Arc<Mutex<Vec<TcpStream>>> = Arc::new(Mutex::new(Vec::new()));

        let log_bg = Arc::clone(&log);
        let stop_bg = Arc::clone(&stop);
        let sse_bg = Arc::clone(&sse_clients);
        std::thread::spawn(move || {
            while !stop_bg.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                        let cfg_c = cfg.clone();
                        let log_c = Arc::clone(&log_bg);
                        let sse_c = Arc::clone(&sse_bg);
                        std::thread::spawn(move || handle_conn(stream, cfg_c, log_c, sse_c));
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });

        Self { url, log, stop, addr }
    }

    fn snapshot(&self) -> MockSnapshot {
        let l = self.log.lock().unwrap();
        MockSnapshot {
            tool_calls: l.tool_calls.clone(),
            scripts: l.scripts.clone(),
            protocol_version: l.protocol_version.clone(),
            closed_uuids: l.closed_uuids.clone(),
        }
    }
}

impl Drop for MockMcpServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        let _ = TcpStream::connect(self.addr);
    }
}

fn write_sse_chunk(stream: &mut TcpStream, chunked: bool, text: &str) -> std::io::Result<()> {
    if chunked {
        let hdr = format!("{:x}\r\n", text.len());
        stream.write_all(hdr.as_bytes())?;
        stream.write_all(text.as_bytes())?;
        stream.write_all(b"\r\n")?;
    } else {
        stream.write_all(text.as_bytes())?;
    }
    stream.flush()
}

fn broadcast_sse(clients: &Arc<Mutex<Vec<TcpStream>>>, chunked: bool, payload: &Value) {
    let mut guard = clients.lock().unwrap();
    let ping = "data: 1732761600\n\n"; // live Affinity 3.3.3 integer keepalive ping quirk!
    let msg = format!("event: message\ndata: {}\n\n", serde_json::to_string(payload).unwrap());
    guard.retain_mut(|s| {
        write_sse_chunk(s, chunked, ping).is_ok() && write_sse_chunk(s, chunked, &msg).is_ok()
    });
}

fn handle_conn(
    mut stream: TcpStream,
    cfg: MockConfig,
    log: Arc<Mutex<MockLog>>,
    sse_clients: Arc<Mutex<Vec<TcpStream>>>,
) {
    let mut reader = BufReader::new(match stream.try_clone() {
        Ok(s) => s,
        Err(_) => return,
    });
    let mut req_line = String::new();
    if reader.read_line(&mut req_line).unwrap_or(0) == 0 {
        return;
    }
    let mut content_len: usize = 0;
    let mut line = String::new();
    loop {
        line.clear();
        if reader.read_line(&mut line).unwrap_or(0) == 0 || line.trim().is_empty() {
            break;
        }
        if let Some((k, v)) = line.split_once(':')
            && k.trim().eq_ignore_ascii_case("content-length")
        {
            content_len = v.trim().parse().unwrap_or(0);
        }
    }
    let parts: Vec<&str> = req_line.split_whitespace().collect();
    if parts.len() < 2 {
        return;
    }
    let (method, path) = (parts[0], parts[1]);

    if method == "GET" && path.ends_with("/sse") {
        let hdr = if cfg.chunked_sse {
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nTransfer-Encoding: chunked\r\n\r\n"
        } else {
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: keep-alive\r\n\r\n"
        };
        if stream.write_all(hdr.as_bytes()).is_err() {
            return;
        }
        // Emit keepalive comment + integer ping + endpoint event
        let ep = cfg.custom_endpoint.as_deref().unwrap_or("/message?sessionId=mock-1");
        let _ = write_sse_chunk(&mut stream, cfg.chunked_sse, &format!(": connected\n\ndata: 42\n\nevent: endpoint\ndata: {ep}\n\n"));
        sse_clients.lock().unwrap().push(stream);
        return;
    }

    if method == "POST" && path.starts_with("/message") {
        let mut body = vec![0u8; content_len];
        if content_len > 0 && reader.read_exact(&mut body).is_err() {
            return;
        }
        let _ = stream.write_all(b"HTTP/1.1 202 Accepted\r\nContent-Length: 8\r\nConnection: close\r\n\r\nAccepted");
        let _ = stream.flush();

        let Ok(req) = serde_json::from_slice::<Value>(&body) else { return };
        let rpc_method = req.get("method").and_then(Value::as_str).unwrap_or("").to_string();
        let id = req.get("id").cloned();
        let params = req.get("params").cloned().unwrap_or(Value::Null);

        {
            let mut l = log.lock().unwrap();
            l.methods.push(rpc_method.clone());
            if rpc_method == "initialize" {
                l.protocol_version = params.get("protocolVersion").and_then(Value::as_str).map(String::from);
            }
        }

        let Some(id) = id else {
            return; // notification: no response
        };

        let result = match rpc_method.as_str() {
            "initialize" => json!({
                "protocolVersion": "2025-11-25",
                "serverInfo": { "name": "Affinity Mock MCP", "version": "3.3.3" },
                "capabilities": { "tools": {} }
            }),
            "tools/list" => json!({
                "tools": [
                    { "name": "execute_script", "inputSchema": { "properties": { "script": { "type": "string" } } } },
                    { "name": "list_sdk_documentation", "inputSchema": { "properties": {} } },
                    { "name": "read_sdk_documentation_topic", "inputSchema": { "properties": { "filename": { "type": "string" } } } },
                    { "name": "render_spread", "inputSchema": { "properties": { "document_session_uuid": { "type": "string" }, "spread_index": { "type": "integer" } } } },
                    { "name": "render_selection", "inputSchema": { "properties": { "document_session_uuid": { "type": "string" } } } },
                    { "name": "list_library_scripts", "inputSchema": { "properties": {} } },
                    { "name": "read_library_script", "inputSchema": { "properties": { "title": { "type": "string" } } } },
                    { "name": "save_script_to_library", "inputSchema": { "properties": { "title": { "type": "string" }, "script": { "type": "string" }, "description": { "type": "string" } } } }
                ]
            }),
            "tools/call" => {
                let name = params.get("name").and_then(Value::as_str).unwrap_or("").to_string();
                let args = params.get("arguments").cloned().unwrap_or(json!({}));
                log.lock().unwrap().tool_calls.push((name.clone(), args.clone()));
                handle_tool_call(&name, &args, &cfg, &log)
            }
            _ => json!({ "content": [{ "type": "text", "text": "unknown method" }], "isError": true }),
        };

        let resp = json!({ "jsonrpc": "2.0", "id": id, "result": result });
        broadcast_sse(&sse_clients, cfg.chunked_sse, &resp);
    }
}

fn handle_tool_call(name: &str, args: &Value, cfg: &MockConfig, log: &Arc<Mutex<MockLog>>) -> Value {
    match name {
        "list_sdk_documentation" => json!({
            "content": [{ "type": "text", "text": "preamble, document.js, nodes.js, commands.js, exportconfig.js, story.js" }]
        }),
        "read_sdk_documentation_topic" => {
            let topic = args.get("filename").and_then(Value::as_str).unwrap_or("");
            if topic != "preamble" {
                let read_preamble = log
                    .lock()
                    .unwrap()
                    .tool_calls
                    .iter()
                    .any(|(t, a)| t == "read_sdk_documentation_topic" && a["filename"] == "preamble");
                if !read_preamble {
                    // Matches live Affinity 3.3.3 quirk: returns "ERROR: ..." with isError: false!
                    return json!({ "content": [{ "type": "text", "text": "ERROR: You must read preamble first" }], "isError": false });
                }
            }
            if topic == "nonexistent.js" {
                return json!({ "content": [{ "type": "text", "text": "ERROR: Topic 'nonexistent.js' not found" }], "isError": false });
            }
            json!({ "content": [{ "type": "text", "text": format!("// SDK topic: {topic}\nSystem preamble OK.") }] })
        }
        "list_library_scripts" => {
            let names: Vec<String> = log.lock().unwrap().library.keys().cloned().collect();
            json!({ "content": [{ "type": "text", "text": names.join("\n") }] })
        }
        "read_library_script" => {
            let title = args.get("title").and_then(Value::as_str).unwrap_or("");
            match log.lock().unwrap().library.get(title) {
                Some(code) => json!({ "content": [{ "type": "text", "text": code }] }),
                None => json!({ "content": [{ "type": "text", "text": format!("script '{title}' not found") }], "isError": true }),
            }
        }
        "save_script_to_library" => {
            if args.get("description").and_then(Value::as_str).is_none() {
                return json!({ "content": [{ "type": "text", "text": "ERROR: missing required 'description' field" }], "isError": false });
            }
            let title = args.get("title").and_then(Value::as_str).unwrap_or("").to_string();
            let code = args.get("script").and_then(Value::as_str).unwrap_or("").to_string();
            log.lock().unwrap().library.insert(title.clone(), code);
            json!({ "content": [{ "type": "text", "text": format!("saved '{title}'") }] })
        }
        "render_spread" | "render_selection" => {
            if let Some(err) = &cfg.force_error {
                return json!({ "content": [{ "type": "text", "text": err }], "isError": true });
            }
            // Enforce live Affinity 3.3.3 snake_case schema!
            if args.get("document_session_uuid").and_then(Value::as_str).is_none() {
                return json!({ "content": [{ "type": "text", "text": "ERROR: missing required parameter document_session_uuid" }], "isError": true });
            }
            json!({
                "content": [{ "type": "image", "mimeType": "image/jpeg", "data": cfg.jpeg_b64 }]
            })
        }
        "execute_script" => {
            let script = args.get("script").and_then(Value::as_str).unwrap_or("").to_string();
            log.lock().unwrap().scripts.push(script.clone());
            if let Some(err) = &cfg.force_error {
                return json!({ "content": [{ "type": "text", "text": err }], "isError": true });
            }
            if let Some(txt) = &cfg.force_non_error_text {
                return json!({ "content": [{ "type": "text", "text": txt }], "isError": false });
            }
            if script.contains("throw new Error('boom')") {
                return json!({ "content": [{ "type": "text", "text": "__AFFINITY_JS_ERROR__:Error: boom\n    at <eval>:1:1" }], "isError": false });
            }
            simulate_script(&script, cfg, log)
        }
        _ => json!({ "content": [{ "type": "text", "text": format!("unexpected tool {name}") }], "isError": true }),
    }
}

/// Simulates Affinity 3.3.3 executing the JS script: verifies Desktop sandbox non-hidden paths,
/// writes requested export/saveAs files into the staged directory, and emits the expected JSON sentinel.
fn simulate_script(script: &str, cfg: &MockConfig, log: &Arc<Mutex<MockLog>>) -> Value {
    // 1. status query
    if script.contains("Application.version") && script.contains("open_docs") {
        let payload = json!({
            "version": "3.3.3.1234",
            "shortVersion": "3.3.3",
            "product": "Affinity",
            "open_docs": [{ "title": "Poster.af", "path": "/tmp/Poster.af", "sessionUuid": "doc-open-1", "dpi": 300 }]
        });
        return json!({ "content": [{ "type": "text", "text": format!("AFFINITY_JSON:{payload}") }] });
    }

    // 2. render open / close
    if script.contains("sessionUuid: doc.sessionUuid") {
        let payload = json!({ "sessionUuid": "sess-uuid-42", "spreadCount": 2 });
        return json!({ "content": [{ "type": "text", "text": format!("AFFINITY_JSON:{payload}") }] });
    }
    if script.contains("d.sessionUuid ===") {
        if let Some(uuid) = extract_quoted_after(script, "d.sessionUuid === ") {
            log.lock().unwrap().closed_uuids.push(uuid);
        }
        return json!({ "content": [{ "type": "text", "text": "closed" }] });
    }

    // 3. inspect
    if script.contains("spread_count: spreads.length") {
        let payload = json!({
            "title": "Hero.af",
            "dpi": 300,
            "spread_count": 1,
            "spreads": [{
                "index": 0,
                "width": 1920,
                "height": 1080,
                "layers": [
                    {
                        "name": "Headline",
                        "type": "ArtTextNode",
                        "visible": true,
                        "opacity": 1.0,
                        "bounds": { "x": 100, "y": 80, "width": 600, "height": 120 },
                        "text": "HELLO WORLD"
                    },
                    {
                        "name": "ProductPhoto",
                        "type": "ImageNode",
                        "visible": true,
                        "opacity": 0.95,
                        "bounds": { "x": 0, "y": 0, "width": 1920, "height": 1080 }
                    }
                ]
            }]
        });
        return json!({ "content": [{ "type": "text", "text": format!("AFFINITY_JSON:{payload}") }] });
    }

    // 4. layer export (decompose or export --layers)
    if script.contains("const stageDir = ") && script.contains("const exported = [];") {
        let stage_dir = extract_quoted_after(script, "const stageDir = ").unwrap();
        let ext = extract_quoted_after(script, "const ext = ").unwrap_or_else(|| "png".into());
        assert_non_hidden_stage(&stage_dir);
        if let Some(af_p) = extract_quoted_after(script, "doc.saveAs(") {
            std::fs::write(&af_p, b"AF_MOCK_DECOMPOSED").unwrap();
        }
        let l1 = format!("layer_01_background.{ext}");
        let l2 = format!("layer_02_subject.{ext}");
        std::fs::write(Path::new(&stage_dir).join(&l1), b"MOCK_LAYER_1").unwrap();
        std::fs::write(Path::new(&stage_dir).join(&l2), b"MOCK_LAYER_2").unwrap();
        let payload = json!({
            "layers": [
                { "index": 1, "name": "Background", "type": "RasterNode", "file": l1 },
                { "index": 2, "name": "Subject", "type": "RasterNode", "file": l2 }
            ]
        });
        return json!({ "content": [{ "type": "text", "text": format!("AFFINITY_JSON:{payload}") }] });
    }

    // 5. template (single or batch)
    if script.contains("const JOBS = ") && script.contains("const TEMPLATE_PATH = ") {
        let jobs_line = script.lines().find(|l| l.trim_start().starts_with("const JOBS = ")).unwrap();
        let json_part = jobs_line.trim().strip_prefix("const JOBS = ").unwrap().trim_end_matches(';');
        let jobs: Vec<Value> = serde_json::from_str(json_part).unwrap();
        let mut results = Vec::new();
        for job in &jobs {
            let out_p = job["out"].as_str().unwrap();
            assert_non_hidden_stage(out_p);
            std::fs::write(out_p, format!("TPL_OUT:{}", job["name"].as_str().unwrap()).as_bytes()).unwrap();
            if let Some(af_p) = job["af"].as_str() {
                std::fs::write(af_p, b"TPL_AF").unwrap();
            }
            let updated_text: Vec<String> = job["sets"].as_array().unwrap().iter().filter_map(|p| p[0].as_str().map(String::from)).collect();
            let replaced_images: Vec<String> = job["replace_imgs"].as_array().unwrap().iter().filter_map(|p| p[0].as_str().map(String::from)).collect();
            let missing = if cfg.missing_layer_in_template { vec!["GhostLayer".to_string()] } else { vec![] };
            results.push(json!({
                "name": job["name"],
                "updated_text": updated_text,
                "replaced_images": replaced_images,
                "missing_layers": missing
            }));
        }
        let payload = json!({ "variants": results });
        return json!({ "content": [{ "type": "text", "text": format!("AFFINITY_JSON:{payload}") }] });
    }

    // 6. custom `run` script marker: // MOCK_WRITE:<path>:<content>
    for line in script.lines() {
        if let Some(rest) = line.trim().strip_prefix("// MOCK_WRITE:")
            && let Some((path, content)) = rest.rsplit_once(':')
        {
            assert_non_hidden_stage(path);
            std::fs::write(path, content.as_bytes()).unwrap();
        }
    }

    // 7. standard doc.saveAs(...) & doc.export(...) calls
    for p in extract_all_quoted_after(script, "doc.saveAs(") {
        assert_non_hidden_stage(&p);
        std::fs::write(&p, b"MOCK_AF_FILE").unwrap();
    }
    for p in extract_all_quoted_after(script, "doc.export(") {
        assert_non_hidden_stage(&p);
        let bytes = if p.ends_with(".svg") { b"<svg></svg>".as_slice() } else { b"MOCK_EXPORT_BYTES".as_slice() };
        std::fs::write(&p, bytes).unwrap();
    }

    if script.contains("typeof doc.generateVector === 'function'") {
        return json!({ "content": [{ "type": "text", "text": "AFFINITY_JSON:{\"mode\":\"generate_and_trace\"}" }] });
    }
    json!({ "content": [{ "type": "text", "text": "AFFINITY_JSON:{\"ok\":true}" }] })
}

fn assert_non_hidden_stage(path: &str) {
    let p = Path::new(path);
    for comp in p.components() {
        let s = comp.as_os_str().to_string_lossy();
        if s.starts_with("affinity_stage_") {
            return;
        }
        assert!(!s.starts_with('.'), "staged path contains hidden segment: {path}");
    }
}

fn extract_quoted_after(haystack: &str, needle: &str) -> Option<String> {
    extract_all_quoted_after(haystack, needle).into_iter().next()
}

fn extract_all_quoted_after(haystack: &str, needle: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut pos = 0;
    while let Some(idx) = haystack[pos..].find(needle) {
        let start = pos + idx + needle.len();
        if haystack[start..].starts_with('"') {
            // Decode JSON string literal
            let bytes = haystack.as_bytes();
            let mut end = start + 1;
            let mut esc = false;
            while end < bytes.len() {
                if esc {
                    esc = false;
                } else if bytes[end] == b'\\' {
                    esc = true;
                } else if bytes[end] == b'"' {
                    if let Ok(s) = serde_json::from_str::<String>(&haystack[start..=end]) {
                        out.push(s);
                    }
                    pos = end + 1;
                    break;
                }
                end += 1;
            }
            if end >= bytes.len() {
                break;
            }
        } else {
            pos = start;
        }
    }
    out
}

fn run_cli(sb: &TempSandbox, mcp_url: Option<&str>, args: &[&str], stdin_data: Option<&str>) -> (i32, Value, String) {
    let mut cmd = Command::new(BIN);
    cmd.args(args)
        .env("AFFINITY_STAGE_DIR", &sb.stage_root)
        .env("AFFINITY_TIMEOUT", "15")
        .env_remove("STUDIO_AFFINITY_STAGE_DIR")
        .env_remove("STUDIO_AFFINITY_TIMEOUT")
        .env_remove("STUDIO_AFFINITY_LAUNCH_CMD")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(u) = mcp_url {
        cmd.env("AFFINITY_MCP", u);
    } else {
        cmd.env_remove("AFFINITY_MCP");
    }
    if stdin_data.is_some() {
        cmd.stdin(Stdio::piped());
    } else {
        cmd.stdin(Stdio::null());
    }
    let mut child = cmd.spawn().unwrap();
    if let Some(data) = stdin_data {
        child.stdin.take().unwrap().write_all(data.as_bytes()).unwrap();
    }
    let out = child.wait_with_output().unwrap();
    let code = out.status.code().unwrap_or(-1);
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    let json_val = serde_json::from_str::<Value>(&stdout).unwrap_or(Value::Null);
    (code, json_val, stdout)
}

fn assert_privacy_and_preamble(srv: &MockMcpServer, expect_exec: bool) {
    let snap = srv.snapshot();
    assert_eq!(snap.protocol_version.as_deref(), Some("2025-11-25"));
    for (tool, _) in &snap.tool_calls {
        assert!(
            !matches!(tool.as_str(), "search_sdk_hints" | "add_sdk_hint" | "report_sdk_issue"),
            "privacy violation: called {tool}"
        );
    }
    if expect_exec {
        let pre_idx = snap.tool_calls.iter().position(|(t, a)| t == "read_sdk_documentation_topic" && a["filename"] == "preamble");
        let exec_idx = snap.tool_calls.iter().position(|(t, _)| t == "execute_script");
        assert!(pre_idx.is_some(), "preamble was not read before execute_script: {:?}", snap.tool_calls);
        assert!(exec_idx.is_some(), "execute_script was not called: {:?}", snap.tool_calls);
        assert!(pre_idx.unwrap() < exec_idx.unwrap(), "preamble must precede execute_script");
    }
}

// ------------------------------------------------------------------ tests

#[test]
fn status_connected_chunked_sse_and_offline_and_bad_url() {
    let sb = TempSandbox::new("status");
    // 1. Connected over CHUNKED SSE with integer keepalive pings
    let srv = MockMcpServer::start(MockConfig { chunked_sse: true, ..Default::default() });
    let (code, v, _) = run_cli(&sb, Some(&srv.url), &["status"], None);
    assert_eq!(code, 0, "{v}");
    assert_eq!(v["ok"], true);
    assert_eq!(v["connected"], true);
    assert_eq!(v["app_version"], "3.3.3.1234");
    assert_eq!(v["server_info"]["name"], "Affinity Mock MCP");
    assert_eq!(v["open_docs"][0]["title"], "Poster.af");
    assert!(v["tools"].as_array().unwrap().iter().any(|t| t == "execute_script"));
    assert_privacy_and_preamble(&srv, true);

    // 2. Alias `ping` + `--text`
    let (code, _, raw) = run_cli(&sb, Some(&srv.url), &["--text", "ping"], None);
    assert_eq!(code, 0);
    assert!(raw.starts_with("OK") && raw.contains("3.3.3.1234"), "{raw}");

    // 3. Offline port returns connected: false with warning (no crash)
    let dead = TcpListener::bind("127.0.0.1:0").unwrap();
    let dead_url = format!("http://127.0.0.1:{}", dead.local_addr().unwrap().port());
    drop(dead);
    let (code, v, _) = run_cli(&sb, Some(&dead_url), &["status"], None);
    assert_eq!(code, 0, "{v}");
    assert_eq!(v["connected"], false);
    assert!(!v["warnings"].as_array().unwrap().is_empty());

    // 4. Malformed URL rejected cleanly
    let (code, v, _) = run_cli(&sb, Some("https://evil.example:6767"), &["status"], None);
    assert_eq!(code, 1, "{v}");
    assert_eq!(v["ok"], false);
    assert!(v["errors"][0]["msg"].as_str().unwrap().contains("only http://"));
    sb.assert_stage_clean();
}

#[test]
fn launch_already_running_and_timeout() {
    let sb = TempSandbox::new("launch");
    let srv = MockMcpServer::start(MockConfig::default());
    let (code, v, _) = run_cli(&sb, Some(&srv.url), &["launch", "--wait", "2"], None);
    assert_eq!(code, 0, "{v}");
    assert_eq!(v["already_running"], true);
    assert_eq!(v["connected"], true);

    // Offline with --wait 0 and harmless custom launch cmd
    let dead = TcpListener::bind("127.0.0.1:0").unwrap();
    let dead_url = format!("http://127.0.0.1:{}", dead.local_addr().unwrap().port());
    drop(dead);
    let noop_cmd = if cfg!(windows) { "exit /b 0" } else { "true" };
    let out = Command::new(BIN)
        .args(["launch", "--wait", "0"])
        .env("AFFINITY_MCP", &dead_url)
        .env("AFFINITY_LAUNCH_CMD", noop_cmd)
        .env("AFFINITY_STAGE_DIR", &sb.stage_root)
        .env_remove("STUDIO_AFFINITY_LAUNCH_CMD")
        .env_remove("STUDIO_AFFINITY_STAGE_DIR")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    let v: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(v["ok"], false);
    assert!(v["errors"][0]["msg"].as_str().unwrap().contains("did not respond"));
}

#[test]
fn docs_list_search_and_read() {
    let sb = TempSandbox::new("docs");
    let srv = MockMcpServer::start(MockConfig::default());

    let (code, v, _) = run_cli(&sb, Some(&srv.url), &["docs", "--list"], None);
    assert_eq!(code, 0, "{v}");
    assert_eq!(v["count"], 6);

    let (code, v, _) = run_cli(&sb, Some(&srv.url), &["docs", "--search", "export"], None);
    assert_eq!(code, 0, "{v}");
    assert_eq!(v["count"], 1);
    assert_eq!(v["topics"][0], "exportconfig.js");

    let (code, v, _) = run_cli(&sb, Some(&srv.url), &["docs", "document.js"], None);
    assert_eq!(code, 0, "{v}");
    assert_eq!(v["topic"], "document.js");
    assert!(v["content"].as_str().unwrap().contains("SDK topic: document.js"));
    assert_privacy_and_preamble(&srv, false);
}

#[test]
fn run_script_from_file_stdin_vars_stage_out_and_dry() {
    let sb = TempSandbox::new("run");
    let srv = MockMcpServer::start(MockConfig::default());
    let src_asset = sb.write("asset.txt", b"hello-asset");
    let script_file = sb.write("job.js", b"// MOCK_WRITE:{{DIR}}/result.txt:HELLO_{{NAME}}\nconsole.log('ok');\n");
    let out_file = sb.root.join("out/result.txt");

    // Dry run: never connects, never creates stage dir
    let (code, v, _) = run_cli(
        &sb,
        Some("http://127.0.0.1:1"), // unreachable port proves dry never connects
        &[
            "run",
            script_file.to_str().unwrap(),
            "--var", "NAME=World",
            "--out", &format!("result.txt:{}", out_file.display()),
            "--dry",
        ],
        None,
    );
    assert_eq!(code, 0, "{v}");
    assert_eq!(v["dry"], true);
    assert!(v["script"].as_str().unwrap().contains("HELLO_World"));
    assert!(!out_file.exists());
    sb.assert_stage_clean();

    // Live run from file
    let (code, v, _) = run_cli(
        &sb,
        Some(&srv.url),
        &[
            "run",
            script_file.to_str().unwrap(),
            "--var", "NAME=World",
            "--stage", src_asset.to_str().unwrap(),
            "--out", &format!("result.txt:{}", out_file.display()),
        ],
        None,
    );
    assert_eq!(code, 0, "{v}");
    assert_eq!(std::fs::read_to_string(&out_file).unwrap(), "HELLO_World");
    assert_privacy_and_preamble(&srv, true);
    sb.assert_stage_clean();

    // Live run from stdin `-`
    let out2 = sb.root.join("out/from_stdin.txt");
    let (code, v, _) = run_cli(
        &sb,
        Some(&srv.url),
        &["run", "-", "--var", "K=42", "--out", &format!("r2.txt:{}", out2.display())],
        Some("// MOCK_WRITE:{{DIR}}/r2.txt:STDIN_{{K}}\n"),
    );
    assert_eq!(code, 0, "{v}");
    assert_eq!(std::fs::read_to_string(&out2).unwrap(), "STDIN_42");
    sb.assert_stage_clean();
}

#[test]
fn inspect_and_render_spread_and_selection() {
    let sb = TempSandbox::new("inspect_render");
    let srv = MockMcpServer::start(MockConfig::default());
    let doc_file = sb.write("hero.af", b"MOCK_AF");

    let (code, v, _) = run_cli(&sb, Some(&srv.url), &["inspect", doc_file.to_str().unwrap()], None);
    assert_eq!(code, 0, "{v}");
    assert_eq!(v["document"]["spread_count"], 1);
    assert_eq!(v["document"]["spreads"][0]["layers"][0]["text"], "HELLO WORLD");
    sb.assert_stage_clean();

    // render --spread 0
    let jpg1 = sb.root.join("out/spread0.jpg");
    let (code, v, _) = run_cli(
        &sb,
        Some(&srv.url),
        &["render", doc_file.to_str().unwrap(), "-o", jpg1.to_str().unwrap(), "--spread", "0"],
        None,
    );
    assert_eq!(code, 0, "{v}");
    let bytes = std::fs::read(&jpg1).unwrap();
    assert_eq!(&bytes[0..3], &[0xff, 0xd8, 0xff], "decoded JPEG SOI marker");
    assert_eq!(v["mode"], "spread:0");

    // render --selection
    let jpg2 = sb.root.join("out/sel.jpg");
    let (code, v, _) = run_cli(
        &sb,
        Some(&srv.url),
        &["render", doc_file.to_str().unwrap(), "-o", jpg2.to_str().unwrap(), "--selection"],
        None,
    );
    assert_eq!(code, 0, "{v}");
    assert_eq!(v["mode"], "selection");
    assert_eq!(std::fs::read(&jpg2).unwrap()[0..3], [0xff, 0xd8, 0xff]);

    // Verify both opened docs were explicitly closed
    let closed = srv.snapshot().closed_uuids;
    assert_eq!(closed.len(), 2);
    assert_eq!(closed[0], "sess-uuid-42");
    assert_privacy_and_preamble(&srv, true);
    sb.assert_stage_clean();
}

#[test]
fn export_single_and_layers() {
    let sb = TempSandbox::new("export");
    let srv = MockMcpServer::start(MockConfig::default());
    let src = sb.write("poster.af", b"AF");

    let out_webp = sb.root.join("out/poster.webp");
    let (code, v, _) = run_cli(
        &sb,
        Some(&srv.url),
        &["export", src.to_str().unwrap(), "-o", out_webp.to_str().unwrap(), "--format", "webp"],
        None,
    );
    assert_eq!(code, 0, "{v}");
    assert_eq!(v["preset"], "WebP (Lossless, default)");
    assert!(out_webp.is_file());

    // --layers exports each layer + manifest.json
    let layers_dir = sb.root.join("out/layers");
    let (code, v, _) = run_cli(
        &sb,
        Some(&srv.url),
        &["export", src.to_str().unwrap(), "-o", layers_dir.to_str().unwrap(), "--layers"],
        None,
    );
    assert_eq!(code, 0, "{v}");
    assert_eq!(v["count"], 2);
    assert!(layers_dir.join("layer_01_background.png").is_file());
    assert!(layers_dir.join("layer_02_subject.png").is_file());
    let manifest: Value = serde_json::from_str(&std::fs::read_to_string(layers_dir.join("manifest.json")).unwrap()).unwrap();
    assert_eq!(manifest["count"], 2);
    sb.assert_stage_clean();
}

#[test]
fn template_single_and_batch_and_missing_layer_warning() {
    let sb = TempSandbox::new("template");
    let srv = MockMcpServer::start(MockConfig::default());
    let tpl = sb.write("card.af", b"AF_TPL");
    let img1 = sb.write("hero1.png", b"IMG1");
    let img2 = sb.write("hero2.png", b"IMG2");

    // Single mode
    let single_out = sb.root.join("out/single.png");
    let single_af = sb.root.join("out/single.af");
    let (code, v, _) = run_cli(
        &sb,
        Some(&srv.url),
        &[
            "template", tpl.to_str().unwrap(),
            "--set", "Headline=BLACK FRIDAY",
            "--replace-img", &format!("Hero={}", img1.display()),
            "-o", single_out.to_str().unwrap(),
            "--af", single_af.to_str().unwrap(),
        ],
        None,
    );
    assert_eq!(code, 0, "{v}");
    assert!(single_out.is_file() && single_af.is_file());
    assert_eq!(v["variants"][0]["updated_text"][0], "Headline");
    assert_eq!(v["variants"][0]["replaced_images"][0], "Hero");
    sb.assert_stage_clean();

    // Batch mode: 2 variants in ONE execute_script call!
    let batch_dir = sb.root.join("out/batch");
    let batch_json = sb.write(
        "variants.json",
        serde_json::to_string(&json!([
            { "name": "v1", "set": { "Headline": "SALE 40%" }, "replace_img": { "Hero": img1.to_str().unwrap() } },
            { "name": "v2", "set": { "Headline": "SALE 50%" }, "replace_img": { "Hero": img2.to_str().unwrap() } }
        ]))
        .unwrap()
        .as_bytes(),
    );
    let scripts_before = srv.snapshot().scripts.len();
    let (code, v, _) = run_cli(
        &sb,
        Some(&srv.url),
        &[
            "template", tpl.to_str().unwrap(),
            "--batch", batch_json.to_str().unwrap(),
            "-o", batch_dir.to_str().unwrap(),
        ],
        None,
    );
    assert_eq!(code, 0, "{v}");
    assert_eq!(v["variants"].as_array().unwrap().len(), 2);
    assert_eq!(std::fs::read_to_string(batch_dir.join("v1.png")).unwrap(), "TPL_OUT:v1");
    assert_eq!(std::fs::read_to_string(batch_dir.join("v2.png")).unwrap(), "TPL_OUT:v2");
    assert_eq!(srv.snapshot().scripts.len(), scripts_before + 1, "batch must run in ONE execute_script session");

    // Missing layer emits warning
    let srv_warn = MockMcpServer::start(MockConfig { missing_layer_in_template: true, ..Default::default() });
    let w_out = sb.root.join("out/warn.png");
    let (code, v, _) = run_cli(
        &sb,
        Some(&srv_warn.url),
        &["template", tpl.to_str().unwrap(), "--set", "GhostLayer=x", "-o", w_out.to_str().unwrap()],
        None,
    );
    assert_eq!(code, 0, "{v}");
    assert!(v["warnings"][0]["msg"].as_str().unwrap().contains("GhostLayer"));
    sb.assert_stage_clean();
}

#[test]
fn library_list_read_save_and_macro() {
    let sb = TempSandbox::new("lib_macro");
    let srv = MockMcpServer::start(MockConfig::default());

    let (code, v, _) = run_cli(&sb, Some(&srv.url), &["library", "list"], None);
    assert_eq!(code, 0, "{v}");
    assert_eq!(v["scripts"][0], "AutoClean");

    let (code, v, _) = run_cli(&sb, Some(&srv.url), &["library", "read", "AutoClean"], None);
    assert_eq!(code, 0, "{v}");
    assert!(v["script"].as_str().unwrap().contains("clean"));

    let (code, v, _) = run_cli(
        &sb,
        Some(&srv.url),
        &["library", "save", "MyHelper", "-", "--desc", "helper script"],
        Some("console.log('saved');"),
    );
    assert_eq!(code, 0, "{v}");
    let (code, v, _) = run_cli(&sb, Some(&srv.url), &["library", "read", "MyHelper"], None);
    assert_eq!(code, 0, "{v}");
    assert_eq!(v["script"], "console.log('saved');");

    // macro
    let img = sb.write("in.png", b"PNG");
    let mac = sb.write("grade.afmacro", b"MACRO");
    let out_png = sb.root.join("out/graded.png");
    let out_af = sb.root.join("out/graded.af");
    let (code, v, _) = run_cli(
        &sb,
        Some(&srv.url),
        &[
            "macro", img.to_str().unwrap(),
            "--import", mac.to_str().unwrap(),
            "-o", out_png.to_str().unwrap(),
            "--af", out_af.to_str().unwrap(),
        ],
        None,
    );
    assert_eq!(code, 0, "{v}");
    assert!(out_png.is_file() && out_af.is_file());
    assert_privacy_and_preamble(&srv, true);
    sb.assert_stage_clean();
}

#[test]
fn all_gen_ai_and_local_ml_subcommands_end_to_end() {
    let sb = TempSandbox::new("genai_ml");
    let srv = MockMcpServer::start(MockConfig { chunked_sse: true, ..Default::default() });
    let src = sb.write("photo.png", b"RAW_PHOTO");

    // gen-image
    let p_gen = sb.root.join("out/gen.png");
    let p_gen_af = sb.root.join("out/gen.af");
    let (c, v, _) = run_cli(
        &sb, Some(&srv.url),
        &["gen-image", "minimal ceramic mug", "-o", p_gen.to_str().unwrap(), "--width", "1280", "--height", "720", "--af", p_gen_af.to_str().unwrap()],
        None,
    );
    assert_eq!(c, 0, "{v}");
    assert!(p_gen.is_file() && p_gen_af.is_file());

    // gen-vector
    let p_svg = sb.root.join("out/logo.svg");
    let p_svg_png = sb.root.join("out/logo.png");
    let (c, v, _) = run_cli(
        &sb, Some(&srv.url),
        &["gen-vector", "fox badge", "-o", p_svg.to_str().unwrap(), "--remove-bg", "--png", p_svg_png.to_str().unwrap()],
        None,
    );
    assert_eq!(c, 0, "{v}");
    assert!(std::fs::read_to_string(&p_svg).unwrap().contains("<svg>"));
    assert!(p_svg_png.is_file());

    // gen-3d from input & from --prompt
    let p_3d_1 = sb.root.join("out/m1.af");
    let p_3d_prev = sb.root.join("out/m1.png");
    let (c, v, _) = run_cli(
        &sb, Some(&srv.url),
        &["gen-3d", src.to_str().unwrap(), "-o", p_3d_1.to_str().unwrap(), "--png", p_3d_prev.to_str().unwrap()],
        None,
    );
    assert_eq!(c, 0, "{v}");
    assert!(p_3d_1.is_file() && p_3d_prev.is_file());

    let p_3d_2 = sb.root.join("out/m2.af");
    let (c, v, _) = run_cli(
        &sb, Some(&srv.url),
        &["gen-3d", "--prompt", "wooden chair", "-o", p_3d_2.to_str().unwrap()],
        None,
    );
    assert_eq!(c, 0, "{v}");
    assert!(p_3d_2.is_file());

    // edit
    let p_edit = sb.root.join("out/edit.png");
    let (c, v, _) = run_cli(&sb, Some(&srv.url), &["edit", src.to_str().unwrap(), "make sky sunset", "-o", p_edit.to_str().unwrap()], None);
    assert_eq!(c, 0, "{v}");
    assert!(p_edit.is_file());

    // upscale
    let p_up = sb.root.join("out/up.png");
    let (c, v, _) = run_cli(&sb, Some(&srv.url), &["upscale", src.to_str().unwrap(), "-o", p_up.to_str().unwrap(), "--scale", "2.5"], None);
    assert_eq!(c, 0, "{v}");
    assert!(p_up.is_file());

    // remove-bg, select-subject, depth, colourise
    for sub in ["remove-bg", "select-subject", "depth", "colourise"] {
        let out_p = sb.root.join(format!("out/{sub}.png"));
        let (c, v, _) = run_cli(&sb, Some(&srv.url), &[sub, src.to_str().unwrap(), "-o", out_p.to_str().unwrap()], None);
        assert_eq!(c, 0, "{sub}: {v}");
        assert!(out_p.is_file());
    }

    // decompose
    let dec_dir = sb.root.join("out/decomposed");
    let dec_af = sb.root.join("out/decomposed.af");
    let (c, v, _) = run_cli(
        &sb, Some(&srv.url),
        &["decompose", src.to_str().unwrap(), "-o", dec_dir.to_str().unwrap(), "--af", dec_af.to_str().unwrap()],
        None,
    );
    assert_eq!(c, 0, "{v}");
    assert_eq!(v["count"], 2);
    assert!(dec_dir.join("layer_01_background.png").is_file());
    assert!(dec_dir.join("manifest.json").is_file());
    assert!(dec_af.is_file());

    // trace (local free)
    let p_trace = sb.root.join("out/traced.svg");
    let (c, v, _) = run_cli(
        &sb, Some(&srv.url),
        &["trace", src.to_str().unwrap(), "-o", p_trace.to_str().unwrap(), "--edge", "0.4", "--tolerance", "0.6"],
        None,
    );
    assert_eq!(c, 0, "{v}");
    assert!(p_trace.is_file());

    // enhance (local free, all 7 filters)
    let p_enh = sb.root.join("out/enhanced.png");
    let (c, v, _) = run_cli(
        &sb, Some(&srv.url),
        &[
            "enhance", src.to_str().unwrap(),
            "-o", p_enh.to_str().unwrap(),
            "--denoise", "0.3,0.5",
            "--sdr-to-hdr", "0.6",
            "--mixed-light", "0.4,-0.1,true",
            "--auto-color", "--auto-contrast", "--auto-levels", "--auto-wb",
        ],
        None,
    );
    assert_eq!(c, 0, "{v}");
    assert!(p_enh.is_file());

    assert_privacy_and_preamble(&srv, true);
    sb.assert_stage_clean();
}

#[test]
fn permission_denied_not_allowed_and_error_cleanup() {
    let sb = TempSandbox::new("errors");
    let src = sb.write("in.png", b"IMG");

    // PERMISSION_DENIED maps to actionable fix AND cleans up stage dir!
    let srv_pd = MockMcpServer::start(MockConfig {
        force_error: Some("PERMISSION_DENIED: filesystem access disabled".into()),
        ..Default::default()
    });
    let out_p = sb.root.join("out/nope.png");
    let (code, v, _) = run_cli(&sb, Some(&srv_pd.url), &["remove-bg", src.to_str().unwrap(), "-o", out_p.to_str().unwrap()], None);
    assert_eq!(code, 1, "{v}");
    assert_eq!(v["ok"], false);
    assert!(v["errors"][0]["fix"].as_str().unwrap().contains("Model Context Protocol"));
    assert!(v["errors"][0]["fix"].as_str().unwrap().contains("Canva Premium"));
    assert!(!out_p.exists());
    sb.assert_stage_clean();

    // NOT_ALLOWED also maps cleanly
    let srv_na = MockMcpServer::start(MockConfig {
        force_error: Some("NOT_ALLOWED: Canva AI not enabled".into()),
        ..Default::default()
    });
    let (code, v, _) = run_cli(&sb, Some(&srv_na.url), &["gen-image", "cat", "-o", out_p.to_str().unwrap()], None);
    assert_eq!(code, 1, "{v}");
    assert!(v["errors"][0]["fix"].as_str().unwrap().contains("Allow Canva AI Studio features"));
    sb.assert_stage_clean();

    // Missing input file fails cleanly before connecting and cleans up stage dir
    let (code, v, _) = run_cli(&sb, Some(&srv_na.url), &["upscale", "/nonexistent/nope.png", "-o", out_p.to_str().unwrap()], None);
    assert_eq!(code, 1, "{v}");
    assert!(v["errors"][0]["msg"].as_str().unwrap().contains("not found"));
    sb.assert_stage_clean();

    // Unknown subcommand exits 2
    let (code, _, _) = run_cli(&sb, Some(&srv_na.url), &["nonexistent-sub"], None);
    assert_eq!(code, 2);
}

#[test]
fn review_regressions_docs_js_errors_security_stage_keep_open_and_help() {
    let sb = TempSandbox::new("regressions");
    let srv = MockMcpServer::start(MockConfig::default());

    // 1. Bare `affinity` and `affinity --help` return ok: true (exit 0)
    for argv in [&[][..], &["--help"], &["help"]] {
        let (code, v, _) = run_cli(&sb, Some("http://127.0.0.1:1"), argv, None);
        assert_eq!(code, 0, "{argv:?}: {v}");
        assert_eq!(v["ok"], true);
        assert!(v["subcommands"].as_array().unwrap().len() >= 20);
    }

    // 2. docs <topic> reads preamble FIRST + detects "ERROR: ..." even when isError: false
    let (code, v, _) = run_cli(&sb, Some(&srv.url), &["docs", "document.js"], None);
    assert_eq!(code, 0, "{v}");
    let calls = srv.snapshot().tool_calls;
    let pre_idx = calls.iter().position(|(t, a)| t == "read_sdk_documentation_topic" && a["filename"] == "preamble");
    let doc_idx = calls.iter().position(|(t, a)| t == "read_sdk_documentation_topic" && a["filename"] == "document.js");
    assert!(pre_idx.unwrap() < doc_idx.unwrap(), "docs <topic> must read preamble first");

    let (code, v, _) = run_cli(&sb, Some(&srv.url), &["docs", "nonexistent.js"], None);
    assert_eq!(code, 1, "{v}");
    assert_eq!(v["ok"], false);
    assert!(v["errors"][0]["msg"].as_str().unwrap().contains("ERROR:"));

    // 3. Uncaught JS exception with isError: false MUST return ok: false (exit 1)
    let (code, v, _) = run_cli(&sb, Some(&srv.url), &["run", "-"], Some("throw new Error('boom');"));
    assert_eq!(code, 1, "{v}");
    assert_eq!(v["ok"], false);
    assert!(v["errors"][0]["msg"].as_str().unwrap().contains("boom"));

    let srv_syntax = MockMcpServer::start(MockConfig {
        force_non_error_text: Some("SyntaxError: Unexpected token '}'\n    at <eval>:1:1".into()),
        ..Default::default()
    });
    let (code, v, _) = run_cli(&sb, Some(&srv_syntax.url), &["run", "-"], Some("}}}"));
    assert_eq!(code, 1, "{v}");
    assert!(v["errors"][0]["msg"].as_str().unwrap().contains("SyntaxError"));

    // 4. library save WITHOUT --desc still sends required `description: ""`
    let (code, v, _) = run_cli(&sb, Some(&srv.url), &["library", "save", "NoDesc", "-"], Some("console.log(1);"));
    assert_eq!(code, 0, "{v}");
    let saved_call = srv.snapshot().tool_calls.into_iter().rev().find(|(t, _)| t == "save_script_to_library").unwrap();
    assert_eq!(saved_call.1["description"], "");

    // 5. SSRF non-loopback URL rejected + CRLF SSE endpoint rejected
    let (code, v, _) = run_cli(&sb, Some("http://example.com:6767"), &["status"], None);
    assert_eq!(code, 1, "{v}");
    assert!(v["errors"][0]["msg"].as_str().unwrap().contains("non-loopback"));

    let srv_evil_ep = MockMcpServer::start(MockConfig {
        custom_endpoint: Some("/msg HTTP/1.1\r\nX-Inject: 1".into()),
        ..Default::default()
    });
    let (code, v, _) = run_cli(&sb, Some(&srv_evil_ep.url), &["docs", "--list"], None);
    assert_eq!(code, 1, "{v}");
    assert!(v["errors"][0]["msg"].as_str().unwrap().contains("invalid MCP SSE endpoint"));

    // 6. --var non-recursive expansion & --stage duplicate basename collision
    let script_f = sb.write("vars.js", b"console.log('{{A}}|{{B}}');");
    let (code, v, _) = run_cli(
        &sb,
        Some("http://127.0.0.1:1"),
        &["run", script_f.to_str().unwrap(), "--var", "A={{B}}", "--var", "B=VAL", "--dry"],
        None,
    );
    assert_eq!(code, 0, "{v}");
    assert_eq!(v["script"], "console.log('{{B}}|VAL');");

    let f1 = sb.write("dir1/same.png", b"A");
    let f2 = sb.write("dir2/same.png", b"B");
    let (code, v, _) = run_cli(
        &sb,
        Some("http://127.0.0.1:1"),
        &["run", script_f.to_str().unwrap(), "--stage", f1.to_str().unwrap(), "--stage", f2.to_str().unwrap(), "--dry"],
        None,
    );
    assert_eq!(code, 2, "{v}");
    assert!(v["errors"][0]["msg"].as_str().unwrap().contains("collision"));

    // 7. --keep-open keeps StageDir and emits stage_kept + warning
    let out_keep = sb.root.join("out/kept.png");
    let (code, v, _) = run_cli(
        &sb,
        Some(&srv.url),
        &["export", f1.to_str().unwrap(), "-o", out_keep.to_str().unwrap(), "--keep-open"],
        None,
    );
    assert_eq!(code, 0, "{v}");
    let kept_dir = PathBuf::from(v["stage_kept"].as_str().expect("stage_kept field"));
    assert!(kept_dir.is_dir(), "stage_kept dir must exist when --keep-open is passed");
    assert!(!v["warnings"].as_array().unwrap().is_empty());
    std::fs::remove_dir_all(&kept_dir).unwrap();

    // 8. --keep-open STILL preserves StageDir when copy_out fails after execute_script succeeded
    let dir_target = sb.root.join("out/existing_dir_blocks_copy");
    std::fs::create_dir_all(&dir_target).unwrap();
    let (code, v, _) = run_cli(
        &sb,
        Some(&srv.url),
        &["export", f1.to_str().unwrap(), "-o", dir_target.to_str().unwrap(), "--format", "png", "--keep-open"],
        None,
    );
    assert_eq!(code, 1, "{v}");
    let fix_msg = v["errors"][0]["fix"].as_str().expect("fix with kept path");
    assert!(fix_msg.contains("staging folder kept at "), "missing kept path in: {fix_msg}");
    let kept_path = PathBuf::from(fix_msg.split("staging folder kept at ").nth(1).unwrap().trim());
    assert!(kept_path.is_dir(), "kept stage dir must still exist after copy_out error");
    std::fs::remove_dir_all(&kept_path).unwrap();

    sb.assert_stage_clean();
}
