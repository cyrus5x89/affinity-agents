//! affinity: Affinity Studio 3.3+ MCP client & Gen AI / productivity CLI.
//!
//! Zero extra crates: HTTP/1.1 + SSE MCP client built directly on `std::net::TcpStream` + `serde_json`.
//! Respects Affinity 3.3+ sandbox & privacy rules:
//!   - Desktop sandbox staging via RAII `StageDir` (`~/Desktop/affinity_stage_<pid>_<nonce>`, non-hidden;
//!     overrideable via `AFFINITY_STAGE_DIR` / `STUDIO_AFFINITY_STAGE_DIR` in tests so real Desktop is never touched).
//!   - Reads SDK `preamble` via `read_sdk_documentation_topic` before any `execute_script`.
//!   - Ignores non-Object JSON SSE keepalive/ping frames (verified live Affinity 3.3.3 quirk) and supports
//!     both raw streaming and `Transfer-Encoding: chunked` SSE responses.
//!   - Privacy guard: NEVER calls `search_sdk_hints`, `add_sdk_hint`, or `report_sdk_issue`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{IpAddr, Shutdown, TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use regex::Regex;
use serde_json::{Map, Value, json};

use super::{Ctx, J, Msg, Out, dir_arg, from_value, full, home};

const DEFAULT_MCP_URL: &str = "http://localhost:6767";
const PROTOCOL_VERSION: &str = "2025-11-25";
const JSON_SENTINEL: &str = "AFFINITY_JSON:";
const JS_ERROR_SENTINEL: &str = "__AFFINITY_JS_ERROR__:";
const BLOCKED_PRIVACY_TOOLS: [&str; 3] = ["search_sdk_hints", "add_sdk_hint", "report_sdk_issue"];

const SUBCOMMANDS: &str = "status (ping), launch, docs, run, inspect, render, export, template, library, macro, \
gen-image, gen-vector, gen-3d, edit, upscale, remove-bg, select-subject, decompose, depth, colourise, trace, enhance";

static STAGE_NONCE: AtomicU64 = AtomicU64::new(1);

fn env_var(primary: &str, legacy: &str) -> Option<String> {
    std::env::var(primary)
        .ok()
        .filter(|v| !v.trim().is_empty())
        .or_else(|| std::env::var(legacy).ok().filter(|v| !v.trim().is_empty()))
}

fn env_var_os(primary: &str, legacy: &str) -> Option<std::ffi::OsString> {
    std::env::var_os(primary)
        .filter(|v| !v.is_empty())
        .or_else(|| std::env::var_os(legacy).filter(|v| !v.is_empty()))
}

// ------------------------------------------------------------------ format presets

const FORMAT_PRESETS: [(&str, &str, &str); 10] = [
    ("png", "PNG", "png"),
    ("jpg", "JPEG (Best quality)", "jpg"),
    ("webp", "WebP (Lossless, default)", "webp"),
    ("svg", "SVG (for export)", "svg"),
    ("pdf", "PDF (for export)", "pdf"),
    ("psd", "PSD (preserve editability)", "psd"),
    ("tiff", "TIFF RGB 8-bit", "tiff"),
    ("canva", "Canva Design", "canva"),
    ("exr", "OpenEXR 32-bit linear (layered)", "exr"),
    ("jxl", "JPEG XL (Best Quality)", "jxl"),
];

fn lookup_format(fmt: &str) -> Option<(&'static str, &'static str)> {
    let low = fmt.trim().to_ascii_lowercase();
    let key = match low.as_str() {
        "jpeg" => "jpg",
        "tif" => "tiff",
        other => other,
    };
    FORMAT_PRESETS.iter().find(|(k, _, _)| *k == key).map(|(_, preset, ext)| (*preset, *ext))
}

fn resolve_preset(format: Option<&str>, preset: Option<&str>, out_path: Option<&Path>, default_fmt: &str) -> Result<(String, String), String> {
    if let Some(p) = preset {
        let p = p.trim();
        if p.is_empty() {
            return Err("--preset cannot be empty".into());
        }
        let ext = format
            .and_then(|f| lookup_format(f).map(|(_, e)| e.to_string()))
            .or_else(|| out_path.and_then(|o| o.extension()).map(|e| e.to_string_lossy().to_ascii_lowercase()))
            .unwrap_or_else(|| default_fmt.to_string());
        return Ok((p.to_string(), ext));
    }
    if let Some(f) = format {
        let (p, e) = lookup_format(f).ok_or_else(|| {
            let valid: Vec<&str> = FORMAT_PRESETS.iter().map(|(k, _, _)| *k).collect();
            format!("unknown format '{f}' (valid: {})", valid.join(", "))
        })?;
        return Ok((p.to_string(), e.to_string()));
    }
    if let Some(ext) = out_path.and_then(|o| o.extension()).map(|e| e.to_string_lossy().to_ascii_lowercase())
        && let Some((p, e)) = lookup_format(&ext)
    {
        return Ok((p.to_string(), e.to_string()));
    }
    let (p, e) = lookup_format(default_fmt).unwrap_or(("PNG", "png"));
    Ok((p.to_string(), e.to_string()))
}

// ------------------------------------------------------------------ minimal base64 decoder

fn decode_base64(input: &str) -> Result<Vec<u8>, String> {
    let body = match input.find(";base64,") {
        Some(idx) if input[..idx].starts_with("data:") => &input[idx + 8..],
        _ => input,
    };
    let mut clean: Vec<u8> = Vec::with_capacity(body.len());
    for b in body.bytes() {
        if !b.is_ascii_whitespace() {
            clean.push(b);
        }
    }
    if clean.is_empty() {
        return Ok(Vec::new());
    }
    if !clean.len().is_multiple_of(4) {
        return Err(format!("invalid base64 length ({})", clean.len()));
    }
    let val = |b: u8| -> Result<u8, String> {
        match b {
            b'A'..=b'Z' => Ok(b - b'A'),
            b'a'..=b'z' => Ok(b - b'a' + 26),
            b'0'..=b'9' => Ok(b - b'0' + 52),
            b'+' => Ok(62),
            b'/' => Ok(63),
            _ => Err(format!("invalid base64 byte 0x{b:02x}")),
        }
    };
    let mut out = Vec::with_capacity(clean.len() / 4 * 3);
    let (chunks, _) = clean.as_chunks::<4>();
    for (ci, chunk) in chunks.iter().enumerate() {
        let is_last = (ci + 1) * 4 == clean.len();
        if !is_last && chunk.contains(&b'=') {
            return Err("unexpected '=' padding before end of base64".into());
        }
        let a = val(chunk[0])?;
        let b = val(chunk[1])?;
        if chunk[2] == b'=' {
            if chunk[3] != b'=' {
                return Err("malformed base64 padding".into());
            }
            out.push((a << 2) | (b >> 4));
        } else if chunk[3] == b'=' {
            let c = val(chunk[2])?;
            out.push((a << 2) | (b >> 4));
            out.push((b << 4) | (c >> 2));
        } else {
            let c = val(chunk[2])?;
            let d = val(chunk[3])?;
            out.push((a << 2) | (b >> 4));
            out.push((b << 4) | (c >> 2));
            out.push((c << 6) | d);
        }
    }
    Ok(out)
}

// ------------------------------------------------------------------ Desktop sandbox StageDir (RAII)

struct StageDir {
    path: PathBuf,
    in_counter: usize,
    keep: bool,
}

impl StageDir {
    fn new() -> Result<Self, String> {
        let root = match env_var_os("AFFINITY_STAGE_DIR", "STUDIO_AFFINITY_STAGE_DIR") {
            Some(v) => PathBuf::from(v),
            None => home().ok_or_else(|| "HOME is not set; cannot locate ~/Desktop".to_string())?.join("Desktop"),
        };
        std::fs::create_dir_all(&root).map_err(|e| format!("cannot prepare staging root {}: {e}", root.display()))?;
        let pid = std::process::id();
        let nanos = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_nanos() as u64);
        let seq = STAGE_NONCE.fetch_add(1, Ordering::Relaxed);
        let name = format!("affinity_stage_{pid}_{nanos:x}_{seq}");
        debug_assert!(!name.starts_with('.'));
        let path = root.join(name);
        std::fs::create_dir_all(&path).map_err(|e| format!("cannot create stage dir {}: {e}", path.display()))?;
        Ok(Self { path: full(&path), in_counter: 0, keep: false })
    }

    fn dir(&self) -> &Path {
        &self.path
    }

    fn keep(&mut self) -> PathBuf {
        self.keep = true;
        self.path.clone()
    }

    fn stage_in(&mut self, src: &Path, preferred_name: Option<&str>) -> Result<PathBuf, String> {
        let abs = full(src);
        if !abs.is_file() {
            return Err(format!("input file not found: {}", src.display()));
        }
        self.in_counter += 1;
        let raw_name = preferred_name
            .map(str::to_string)
            .or_else(|| abs.file_name().map(|n| n.to_string_lossy().into_owned()))
            .unwrap_or_else(|| format!("input_{}", self.in_counter));
        let safe = sanitize_filename(&raw_name);
        let dest_name = if preferred_name.is_some() {
            safe
        } else {
            format!("in_{:02}_{safe}", self.in_counter)
        };
        let dest = self.path.join(dest_name);
        std::fs::copy(&abs, &dest).map_err(|e| format!("failed to stage {}: {e}", abs.display()))?;
        Ok(dest)
    }

    fn stage_path(&self, filename: &str) -> Result<PathBuf, String> {
        let p = Path::new(filename);
        if p.is_absolute()
            || filename.is_empty()
            || filename.starts_with('.')
            || filename.contains("..")
            || filename.contains(['/', '\\', '\0'])
        {
            return Err(format!("invalid stage filename '{filename}' (must be a plain non-hidden filename)"));
        }
        Ok(self.path.join(filename))
    }

    fn copy_out(staged: &Path, dest: &Path) -> Result<PathBuf, String> {
        if !staged.is_file() {
            return Err(format!("expected output was not produced by Affinity: {}", staged.display()));
        }
        let abs_dest = full(dest);
        if let Some(parent) = abs_dest.parent() {
            std::fs::create_dir_all(parent).map_err(|e| format!("cannot create output folder {}: {e}", parent.display()))?;
        }
        let part = part_path(&abs_dest);
        if let Err(e) = retry_sharing(|| std::fs::copy(staged, &part)) {
            let _ = std::fs::remove_file(&part);
            return Err(format!("cannot write output {}: {e}", abs_dest.display()));
        }
        if let Err(e) = retry_sharing(|| std::fs::rename(&part, &abs_dest)) {
            let _ = std::fs::remove_file(&part);
            return Err(format!("cannot finalize output {}: {e}", abs_dest.display()));
        }
        Ok(abs_dest)
    }
}

/// On Windows, retry briefly on transient ERROR_SHARING_VIOLATION (32) / ERROR_LOCK_VIOLATION (33)
/// while Affinity or Defender finishes releasing a freshly exported file.
fn retry_sharing<T, F: FnMut() -> std::io::Result<T>>(mut op: F) -> std::io::Result<T> {
    #[cfg(windows)]
    {
        for attempt in 0..5u8 {
            match op() {
                Ok(v) => return Ok(v),
                Err(e) if attempt < 4 && matches!(e.raw_os_error(), Some(32 | 33)) => {
                    std::thread::sleep(Duration::from_millis(50));
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!()
    }
    #[cfg(not(windows))]
    {
        op()
    }
}

impl Drop for StageDir {
    fn drop(&mut self) {
        if !self.keep {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }
}

fn finish_stage(stage: &mut StageDir, keep_open: bool, mut out: Out) -> Out {
    if keep_open {
        let kept = stage.keep();
        out.warnings.push(Msg {
            msg: format!("document left open in Affinity; staging folder kept at {}", kept.display()),
            fix: Some("delete the staging folder after closing the document in Affinity".into()),
        });
        out = out.field("stage_kept", J::Str(kept.display().to_string()));
    }
    out
}

fn copy_err_with_keep(stage: &mut StageDir, keep_open: bool, err: String) -> Out {
    if keep_open {
        let kept = stage.keep();
        return Out::error(
            err,
            Some(format!("document may still be open in Affinity; staging folder kept at {}", kept.display())),
        );
    }
    Out::error(err, None)
}

fn part_path(dest: &Path) -> PathBuf {
    let fname = dest.file_name().map_or_else(|| "out".to_string(), |n| n.to_string_lossy().into_owned());
    let seq = STAGE_NONCE.fetch_add(1, Ordering::Relaxed);
    dest.with_file_name(format!("{fname}.part.{}_{seq}", std::process::id()))
}

fn write_bytes_atomic(dest: &Path, bytes: &[u8]) -> Result<PathBuf, String> {
    let abs_dest = full(dest);
    if let Some(parent) = abs_dest.parent() {
        std::fs::create_dir_all(parent).map_err(|e| format!("cannot create output folder {}: {e}", parent.display()))?;
    }
    let part = part_path(&abs_dest);
    if let Err(e) = std::fs::write(&part, bytes) {
        let _ = std::fs::remove_file(&part);
        return Err(format!("cannot write {}: {e}", abs_dest.display()));
    }
    if let Err(e) = std::fs::rename(&part, &abs_dest) {
        let _ = std::fs::remove_file(&part);
        return Err(format!("cannot finalize {}: {e}", abs_dest.display()));
    }
    Ok(abs_dest)
}

fn sanitize_filename(name: &str) -> String {
    let trimmed = name.trim_start_matches('.');
    let mut out = String::with_capacity(trimmed.len().max(4));
    for c in trimmed.chars() {
        if c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_') {
            out.push(c);
        } else {
            out.push('_');
        }
    }
    let out = out.trim_start_matches('.').to_string();
    if out.is_empty() { "file".to_string() } else { out }
}

// ------------------------------------------------------------------ URL & HTTP/1.1 + SSE MCP client

#[derive(Debug, Clone, PartialEq, Eq)]
struct McpUrl {
    host: String,
    port: u16,
    base_path: String,
    raw: String,
}

fn is_loopback_host(host: &str) -> bool {
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

fn format_host_header(host: &str, port: u16) -> String {
    if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

fn parse_mcp_url(raw: &str) -> Result<McpUrl, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("AFFINITY_MCP is empty".into());
    }
    if trimmed.bytes().any(|b| b <= 0x20 || b == 0x7f) {
        return Err(format!("invalid AFFINITY_MCP URL '{trimmed}': contains whitespace or control characters"));
    }
    let Some(rest) = trimmed.strip_prefix("http://") else {
        return Err(format!("invalid AFFINITY_MCP URL '{trimmed}': only http:// URLs are supported (e.g. {DEFAULT_MCP_URL})"));
    };
    let (authority, path_part) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, ""),
    };
    if authority.is_empty() || authority.contains('@') || path_part.contains(['?', '#']) {
        return Err(format!("invalid AFFINITY_MCP URL '{trimmed}': bad authority or path"));
    }
    let (host, port_opt): (String, Option<&str>) = if let Some(inner) = authority.strip_prefix('[') {
        let Some((h, tail)) = inner.split_once(']') else {
            return Err(format!("invalid AFFINITY_MCP URL '{trimmed}': unclosed IPv6 bracket"));
        };
        if tail.is_empty() {
            (h.to_string(), None)
        } else if let Some(p) = tail.strip_prefix(':') {
            (h.to_string(), Some(p))
        } else {
            return Err(format!("invalid AFFINITY_MCP URL '{trimmed}': unexpected characters after ']'"));
        }
    } else if authority.matches(':').count() > 1 {
        return Err(format!("invalid AFFINITY_MCP URL '{trimmed}': IPv6 literal must be bracketed like http://[::1]:6767"));
    } else if let Some((h, p)) = authority.rsplit_once(':') {
        (h.to_string(), Some(p))
    } else {
        (authority.to_string(), None)
    };
    if host.is_empty() || !host.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b':')) {
        return Err(format!("invalid AFFINITY_MCP URL '{trimmed}': invalid host '{host}'"));
    }
    if !is_loopback_host(&host) {
        return Err(format!(
            "refusing non-loopback AFFINITY_MCP host '{host}': only localhost, 127.0.0.1, or [::1] are allowed"
        ));
    }
    let port: u16 = match port_opt {
        Some(port_str) => port_str
            .parse()
            .ok()
            .filter(|&p| p > 0)
            .ok_or_else(|| format!("invalid AFFINITY_MCP URL '{trimmed}': invalid port '{port_str}'"))?,
        None => 80,
    };
    let base_path = path_part.trim_end_matches('/').to_string();
    let canonical = format!("http://{}{}", format_host_header(&host, port), base_path);
    Ok(McpUrl { host, port, base_path, raw: canonical })
}

fn configured_mcp_url() -> Result<McpUrl, String> {
    match std::env::var("AFFINITY_MCP") {
        Ok(v) if !v.trim().is_empty() => parse_mcp_url(&v),
        _ => parse_mcp_url(DEFAULT_MCP_URL),
    }
}

fn connect_tcp(host: &str, port: u16, timeout: Duration) -> Result<TcpStream, String> {
    let addrs: Vec<_> = (host, port)
        .to_socket_addrs()
        .map_err(|e| format!("cannot resolve {}: {e}", format_host_header(host, port)))?
        .collect();
    if addrs.is_empty() {
        return Err(format!("no addresses resolved for {}", format_host_header(host, port)));
    }
    let deadline = Instant::now() + timeout;
    let mut last_err = None;
    let total = addrs.len();
    for (idx, addr) in addrs.into_iter().enumerate() {
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            break;
        }
        let left = (total - idx) as u32;
        let slice = if left > 1 {
            (rem / left).max(Duration::from_millis(250)).min(rem)
        } else {
            rem
        };
        match TcpStream::connect_timeout(&addr, slice) {
            Ok(s) => return Ok(s),
            Err(e) => last_err = Some(e),
        }
    }
    Err(format!(
        "connection to http://{} failed: {}",
        format_host_header(host, port),
        last_err.map_or_else(|| "timed out".into(), |e| e.to_string())
    ))
}

/// Decodes HTTP/1.1 `Transfer-Encoding: chunked` on the fly so chunked SSE streams work seamlessly.
struct ChunkedReader<R: BufRead> {
    inner: R,
    remaining: usize,
    eof: bool,
    need_crlf: bool,
}

impl<R: BufRead> ChunkedReader<R> {
    fn new(inner: R) -> Self {
        Self { inner, remaining: 0, eof: false, need_crlf: false }
    }

    fn read_chunk_header(&mut self) -> std::io::Result<usize> {
        if self.need_crlf {
            let mut crlf = String::new();
            let n = self.inner.read_line(&mut crlf)?;
            if n == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "premature EOF before chunk CRLF",
                ));
            }
            self.need_crlf = false;
        }
        let mut line = String::new();
        loop {
            line.clear();
            let n = self.inner.read_line(&mut line)?;
            if n == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "premature EOF before final 0-length chunk",
                ));
            }
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let hex = trimmed.split(';').next().unwrap_or("").trim();
            let size = usize::from_str_radix(hex, 16)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, format!("bad chunk size '{hex}': {e}")))?;
            if size == 0 {
                // consume optional trailer lines until empty line; EOF before empty line is truncated
                loop {
                    line.clear();
                    let tn = self.inner.read_line(&mut line)?;
                    if tn == 0 {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::UnexpectedEof,
                            "premature EOF in chunked trailer",
                        ));
                    }
                    if line.trim().is_empty() {
                        break;
                    }
                }
                self.eof = true;
            }
            return Ok(size);
        }
    }
}

impl<R: BufRead> Read for ChunkedReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.eof || buf.is_empty() {
            return Ok(0);
        }
        if self.remaining == 0 {
            self.remaining = self.read_chunk_header()?;
            if self.eof {
                return Ok(0);
            }
        }
        let want = buf.len().min(self.remaining);
        let n = self.inner.read(&mut buf[..want])?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "premature EOF inside chunked body",
            ));
        }
        self.remaining -= n;
        if self.remaining == 0 {
            self.need_crlf = true;
        }
        Ok(n)
    }
}

struct HttpHead {
    status: u16,
    headers: HashMap<String, String>,
}

fn check_deadline(deadline: Instant, what: &str) -> Result<Duration, String> {
    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() {
        return Err(format!("request timed out {what}"));
    }
    Ok(rem)
}

fn read_http_head<R: BufRead>(reader: &mut R) -> Result<HttpHead, String> {
    read_http_head_with(reader, None, || Ok(()))
}

fn read_http_head_with<R: BufRead, F: FnMut() -> Result<(), String>>(
    reader: &mut R,
    deadline: Option<Instant>,
    mut refresh: F,
) -> Result<HttpHead, String> {
    if let Some(dl) = deadline {
        check_deadline(dl, "reading HTTP status")?;
    }
    refresh()?;
    let mut status_line = String::new();
    let n = reader.read_line(&mut status_line).map_err(|e| format!("failed reading HTTP status: {e}"))?;
    if n == 0 {
        return Err("HTTP server closed connection before response".into());
    }
    let parts: Vec<&str> = status_line.trim_end_matches(['\r', '\n']).split_whitespace().collect();
    if parts.len() < 2 || !parts[0].starts_with("HTTP/") {
        return Err(format!("malformed HTTP status line: '{}'", status_line.trim()));
    }
    let status: u16 = parts[1].parse().map_err(|_| format!("invalid HTTP status code '{}'", parts[1]))?;
    let mut headers = HashMap::new();
    let mut line = String::new();
    loop {
        if let Some(dl) = deadline {
            check_deadline(dl, "reading HTTP headers")?;
        }
        refresh()?;
        line.clear();
        let n = reader.read_line(&mut line).map_err(|e| format!("failed reading HTTP headers: {e}"))?;
        if n == 0 {
            break;
        }
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            break;
        }
        if let Some((k, v)) = trimmed.split_once(':') {
            let key = k.trim().to_ascii_lowercase();
            let val = v.trim().to_string();
            headers.entry(key).and_modify(|e: &mut String| { e.push_str(", "); e.push_str(&val); }).or_insert(val);
        }
    }
    Ok(HttpHead { status, headers })
}

fn is_chunked(head: &HttpHead) -> bool {
    head.headers.get("transfer-encoding").is_some_and(|v| v.to_ascii_lowercase().contains("chunked"))
}

#[derive(Debug)]
enum SseEvent {
    Endpoint(String),
    Json(Value),
    Closed(Option<String>),
}

fn parse_sse_stream<R: BufRead>(mut reader: R, tx: &mpsc::Sender<SseEvent>) {
    let mut event_name = String::new();
    let mut data_lines: Vec<String> = Vec::new();
    let mut line = String::new();
    loop {
        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) => {
                if !data_lines.is_empty() {
                    dispatch_sse(&event_name, &data_lines, tx);
                }
                let _ = tx.send(SseEvent::Closed(None));
                break;
            }
            Ok(_) => {
                let s = line.trim_end_matches(['\r', '\n']);
                if s.is_empty() {
                    if !data_lines.is_empty() {
                        dispatch_sse(&event_name, &data_lines, tx);
                        data_lines.clear();
                    }
                    event_name.clear();
                    continue;
                }
                if s.starts_with(':') {
                    continue; // SSE comment / heartbeat
                }
                if let Some(rest) = s.strip_prefix("event:") {
                    event_name = rest.trim().to_string();
                } else if let Some(rest) = s.strip_prefix("data:") {
                    data_lines.push(rest.strip_prefix(' ').unwrap_or(rest).to_string());
                }
            }
            Err(e) => {
                let _ = tx.send(SseEvent::Closed(Some(e.to_string())));
                break;
            }
        }
    }
}

fn dispatch_sse(event_name: &str, data_lines: &[String], tx: &mpsc::Sender<SseEvent>) {
    let data = data_lines.join("\n");
    if event_name == "endpoint" {
        let _ = tx.send(SseEvent::Endpoint(data.trim().to_string()));
        return;
    }
    // Affinity 3.3.3 live quirk: keepalive/ping frames emit a bare JSON integer in `data:`.
    // Only enqueue parsed JSON Objects (JSON-RPC messages), silently ignoring primitives/arrays.
    if let Ok(Value::Object(obj)) = serde_json::from_str::<Value>(&data) {
        let _ = tx.send(SseEvent::Json(Value::Object(obj)));
    }
}

fn resolve_endpoint(base: &McpUrl, endpoint: &str) -> Result<(String, u16, String), String> {
    let ep = endpoint.trim();
    if ep.is_empty() {
        return Err("MCP server emitted an empty endpoint".into());
    }
    if ep.bytes().any(|b| b <= 0x20 || b == 0x7f) || ep.contains('#') {
        return Err(format!("invalid MCP SSE endpoint '{ep}': contains whitespace, control chars, or fragment"));
    }
    if ep.starts_with("http://") || ep.starts_with("https://") {
        let base_only = ep.split_once('?').map_or(ep, |(b, _)| b);
        let parsed = parse_mcp_url(base_only)?;
        if parsed.port != base.port || !is_loopback_host(&parsed.host) {
            return Err(format!(
                "refusing cross-origin MCP SSE endpoint '{ep}' (expected loopback port {})",
                base.port
            ));
        }
        let path_and_query = match ep.strip_prefix("http://").and_then(|r| r.find('/').map(|i| &r[i..])) {
            Some(p) => p.to_string(),
            None => "/".to_string(),
        };
        return Ok((parsed.host, parsed.port, path_and_query));
    }
    if ep.starts_with("//") {
        return Err(format!("invalid MCP SSE endpoint '{ep}': protocol-relative URLs are not allowed"));
    }
    let path = if ep.starts_with('/') {
        ep.to_string()
    } else if base.base_path.is_empty() {
        format!("/{ep}")
    } else {
        format!("{}/{ep}", base.base_path)
    };
    Ok((base.host.clone(), base.port, path))
}

struct McpToolInfo {
    name: String,
    props: Vec<String>,
}

struct ToolResult {
    text: String,
    images: Vec<(String, String)>, // (mime_type, base64_data)
    is_error: bool,
}

struct McpClient {
    post_host: String,
    post_port: u16,
    post_path: String,
    sse_shutdown: TcpStream,
    rx: Receiver<SseEvent>,
    next_id: u64,
    server_info: Option<Value>,
    tools: Vec<McpToolInfo>,
    preamble_read: bool,
    io_timeout: Duration,
}

impl McpClient {
    fn connect(url: McpUrl, connect_timeout: Duration, io_timeout: Duration) -> Result<Self, String> {
        let mut stream = connect_tcp(&url.host, url.port, connect_timeout)?;
        let _ = stream.set_read_timeout(Some(connect_timeout));
        let _ = stream.set_write_timeout(Some(connect_timeout));
        let sse_path = format!("{}/sse", url.base_path);
        let host_hdr = format_host_header(&url.host, url.port);
        let req = format!(
            "GET {sse_path} HTTP/1.1\r\nHost: {host_hdr}\r\nAccept: text/event-stream\r\nCache-Control: no-cache\r\nConnection: keep-alive\r\n\r\n"
        );
        stream.write_all(req.as_bytes()).map_err(|e| format!("failed sending GET /sse: {e}"))?;
        stream.flush().map_err(|e| format!("failed flushing GET /sse: {e}"))?;

        let shutdown_handle = stream.try_clone().map_err(|e| format!("cannot clone SSE socket: {e}"))?;
        let mut reader = BufReader::new(stream);
        let head = read_http_head(&mut reader)?;
        if !(200..300).contains(&head.status) {
            return Err(format!("GET {sse_path} returned HTTP {}", head.status));
        }
        let chunked = is_chunked(&head);
        // Clear read timeout on streaming SSE socket so long-running Gen AI operations don't drop SSE
        let _ = reader.get_ref().set_read_timeout(None);

        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            if chunked {
                let cr = BufReader::new(ChunkedReader::new(reader));
                parse_sse_stream(cr, &tx);
            } else {
                parse_sse_stream(reader, &tx);
            }
        });

        let deadline = Instant::now() + connect_timeout;
        let endpoint = loop {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                let _ = shutdown_handle.shutdown(Shutdown::Both);
                return Err(format!("timed out waiting for MCP SSE endpoint from {}", url.raw));
            }
            match rx.recv_timeout(rem) {
                Ok(SseEvent::Endpoint(ep)) => break ep,
                Ok(SseEvent::Json(_)) => continue,
                Ok(SseEvent::Closed(why)) => {
                    return Err(format!(
                        "SSE stream closed before endpoint ({})",
                        why.unwrap_or_else(|| "EOF".into())
                    ));
                }
                Err(RecvTimeoutError::Timeout) => {
                    let _ = shutdown_handle.shutdown(Shutdown::Both);
                    return Err(format!("timed out waiting for MCP SSE endpoint from {}", url.raw));
                }
                Err(RecvTimeoutError::Disconnected) => {
                    return Err("SSE reader disconnected before endpoint".into());
                }
            }
        };

        let (post_host, post_port, post_path) = match resolve_endpoint(&url, &endpoint) {
            Ok(v) => v,
            Err(e) => {
                let _ = shutdown_handle.shutdown(Shutdown::Both);
                return Err(e);
            }
        };
        let mut client = Self {
            post_host,
            post_port,
            post_path,
            sse_shutdown: shutdown_handle,
            rx,
            next_id: 1,
            server_info: None,
            tools: Vec::new(),
            preamble_read: false,
            io_timeout,
        };
        client.initialize()?;
        Ok(client)
    }

    fn initialize(&mut self) -> Result<(), String> {
        let init_res = self.request(
            "initialize",
            json!({
                "protocolVersion": PROTOCOL_VERSION,
                "capabilities": {},
                "clientInfo": { "name": "affinity-agents", "version": env!("CARGO_PKG_VERSION") }
            }),
            Duration::from_secs(10),
        )?;
        self.server_info = init_res.get("serverInfo").cloned();
        self.notify("notifications/initialized", None)?;
        // Fetch tools/list best-effort so we know exact tool names & inputSchema parameter keys
        if let Ok(v) = self.request("tools/list", json!({}), Duration::from_secs(10))
            && let Some(arr) = v.get("tools").and_then(Value::as_array)
        {
            self.tools = arr
                .iter()
                .filter_map(|t| {
                    let name = t.get("name")?.as_str()?.to_string();
                    let props = t
                        .get("inputSchema")
                        .and_then(|s| s.get("properties"))
                        .and_then(Value::as_object)
                        .map(|m| m.keys().cloned().collect())
                        .unwrap_or_default();
                    Some(McpToolInfo { name, props })
                })
                .collect();
        }
        Ok(())
    }

    fn tool_names(&self) -> Vec<String> {
        self.tools.iter().map(|t| t.name.clone()).collect()
    }

    fn pick_prop<'a>(&self, tool: &str, candidates: &[&'a str], default: &'a str) -> String {
        if let Some(info) = self.tools.iter().find(|t| t.name == tool) {
            for c in candidates {
                if info.props.iter().any(|p| p == c) {
                    return (*c).to_string();
                }
            }
        }
        default.to_string()
    }

    fn post_json(&self, payload: &Value, deadline: Instant) -> Result<Option<Value>, String> {
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err("request timed out before POST".into());
        }
        let body = serde_json::to_string(payload).map_err(|e| format!("JSON encode error: {e}"))?;
        let mut stream = connect_tcp(&self.post_host, self.post_port, rem.min(Duration::from_secs(10)))?;
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err("request timed out after connect".into());
        }
        let _ = stream.set_read_timeout(Some(rem));
        let _ = stream.set_write_timeout(Some(rem.min(Duration::from_secs(15))));
        let host_hdr = format_host_header(&self.post_host, self.post_port);
        let req = format!(
            "POST {} HTTP/1.1\r\nHost: {host_hdr}\r\nContent-Type: application/json\r\nAccept: application/json, text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            self.post_path,
            body.len(),
            body
        );
        stream.write_all(req.as_bytes()).map_err(|e| format!("POST {} failed: {e}", self.post_path))?;
        stream.flush().map_err(|e| format!("POST {} flush failed: {e}", self.post_path))?;

        let mut reader = BufReader::new(stream);
        let head = {
            let sock = reader.get_ref().try_clone().map_err(|e| format!("POST {} clone socket failed: {e}", self.post_path))?;
            read_http_head_with(&mut reader, Some(deadline), || {
                let r = check_deadline(deadline, "reading POST response headers")?;
                let _ = sock.set_read_timeout(Some(r));
                Ok(())
            })?
        };
        if !(200..300).contains(&head.status) {
            let err_rem = deadline.saturating_duration_since(Instant::now()).min(Duration::from_secs(2));
            let _ = reader.get_ref().set_read_timeout(Some(err_rem.max(Duration::from_millis(100))));
            let mut buf = Vec::new();
            const MAX_ERR_BYTES: usize = 4096;
            if is_chunked(&head) {
                let mut cr = ChunkedReader::new(reader).take(MAX_ERR_BYTES as u64);
                let _ = cr.read_to_end(&mut buf);
            } else if let Some(len) = head.headers.get("content-length").and_then(|v| v.trim().parse::<usize>().ok()) {
                let cap = len.min(MAX_ERR_BYTES);
                if cap > 0 {
                    buf.resize(cap, 0);
                    let _ = reader.read_exact(&mut buf);
                }
            } else {
                let _ = reader.take(MAX_ERR_BYTES as u64).read_to_end(&mut buf);
            }
            let err_body = String::from_utf8_lossy(&buf);
            let snippet: String = err_body.trim().chars().take(300).collect();
            return Err(format!("POST {} returned HTTP {}: {}", self.post_path, head.status, snippet));
        }

        // Read optional HTTP response body (202 Accepted usually has empty or "Accepted" body) under overall deadline
        let mut resp_bytes = Vec::new();
        let mut chunk_buf = [0u8; 8192];
        if is_chunked(&head) {
            let sock = reader.get_ref().try_clone().map_err(|e| format!("POST {} clone socket failed: {e}", self.post_path))?;
            let mut cr = ChunkedReader::new(reader);
            loop {
                let r = check_deadline(deadline, "reading POST chunked body")?;
                let _ = sock.set_read_timeout(Some(r));
                match cr.read(&mut chunk_buf) {
                    Ok(0) => break,
                    Ok(n) => resp_bytes.extend_from_slice(&chunk_buf[..n]),
                    Err(e) => return Err(format!("POST {} chunked body read failed: {e}", self.post_path)),
                }
            }
        } else if let Some(len) = head.headers.get("content-length").and_then(|v| v.trim().parse::<usize>().ok()) {
            while resp_bytes.len() < len {
                let r = check_deadline(deadline, "reading POST body")?;
                let _ = reader.get_ref().set_read_timeout(Some(r));
                let want = (len - resp_bytes.len()).min(chunk_buf.len());
                match reader.read(&mut chunk_buf[..want]) {
                    Ok(0) => return Err(format!("POST {} body read failed: unexpected EOF", self.post_path)),
                    Ok(n) => resp_bytes.extend_from_slice(&chunk_buf[..n]),
                    Err(e) => return Err(format!("POST {} body read failed: {e}", self.post_path)),
                }
            }
        } else if head.status != 204 {
            loop {
                let r = check_deadline(deadline, "reading POST body")?;
                let _ = reader.get_ref().set_read_timeout(Some(r));
                match reader.read(&mut chunk_buf) {
                    Ok(0) => break,
                    Ok(n) => resp_bytes.extend_from_slice(&chunk_buf[..n]),
                    Err(e) => return Err(format!("POST {} body read failed: {e}", self.post_path)),
                }
            }
        }

        check_deadline(deadline, "waiting for POST response")?;
        if !resp_bytes.is_empty()
            && let Ok(Value::Object(obj)) = serde_json::from_slice::<Value>(&resp_bytes)
            && (obj.contains_key("result") || obj.contains_key("error"))
        {
            return Ok(Some(Value::Object(obj)));
        }
        Ok(None)
    }

    fn notify(&self, method: &str, params: Option<Value>) -> Result<(), String> {
        let mut obj = Map::new();
        obj.insert("jsonrpc".into(), json!("2.0"));
        obj.insert("method".into(), json!(method));
        if let Some(p) = params {
            obj.insert("params".into(), p);
        }
        let _ = self.post_json(&Value::Object(obj), Instant::now() + Duration::from_secs(10))?;
        Ok(())
    }

    fn request(&mut self, method: &str, params: Value, timeout: Duration) -> Result<Value, String> {
        let deadline = Instant::now() + timeout;
        let id = self.next_id;
        self.next_id += 1;
        let req = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params
        });
        let inline = self.post_json(&req, deadline)?;
        let msg = if let Some(v) = inline
            && id_matches(&v, id)
        {
            v
        } else {
            loop {
                let rem = deadline.saturating_duration_since(Instant::now());
                if rem.is_zero() {
                    return Err(format!("timed out after {}s waiting for MCP response to '{method}'", timeout.as_secs()));
                }
                match self.rx.recv_timeout(rem) {
                    Ok(SseEvent::Json(v)) if id_matches(&v, id) => break v,
                    Ok(SseEvent::Json(_)) | Ok(SseEvent::Endpoint(_)) => continue,
                    Ok(SseEvent::Closed(why)) => {
                        return Err(format!(
                            "MCP SSE stream closed while waiting for '{method}' ({})",
                            why.unwrap_or_else(|| "EOF".into())
                        ));
                    }
                    Err(RecvTimeoutError::Timeout) => {
                        return Err(format!("timed out after {}s waiting for MCP response to '{method}'", timeout.as_secs()));
                    }
                    Err(RecvTimeoutError::Disconnected) => {
                        return Err(format!("MCP SSE stream disconnected while waiting for '{method}'"));
                    }
                }
            }
        };
        if let Some(err) = msg.get("error") {
            let emsg = err.get("message").and_then(Value::as_str).unwrap_or("MCP error");
            let code = err.get("code").and_then(Value::as_i64).map(|c| format!(" (code {c})")).unwrap_or_default();
            return Err(format!("{emsg}{code}"));
        }
        Ok(msg.get("result").cloned().unwrap_or(Value::Null))
    }

    fn call_tool(&mut self, name: &str, arguments: Value) -> Result<ToolResult, String> {
        if BLOCKED_PRIVACY_TOOLS.contains(&name) {
            return Err(format!("refusing to call blocked privacy tool '{name}' (uploads data to Canva)"));
        }
        let res = self.request(
            "tools/call",
            json!({ "name": name, "arguments": arguments }),
            self.io_timeout,
        )?;
        Ok(unpack_tool_result(&res))
    }

    fn ensure_preamble(&mut self) -> Result<(), String> {
        if self.preamble_read {
            return Ok(());
        }
        let key = self.pick_prop("read_sdk_documentation_topic", &["filename", "topic", "name"], "filename");
        let mut args = Map::new();
        args.insert(key, json!("preamble"));
        let res = self.call_tool("read_sdk_documentation_topic", Value::Object(args))?;
        if res.is_error {
            return Err(format!("failed reading SDK preamble: {}", res.text));
        }
        self.preamble_read = true;
        Ok(())
    }

    fn execute_script(&mut self, script: &str) -> Result<(String, Option<Value>), String> {
        self.ensure_preamble()?;
        let wrapped = wrap_js_error_trap(script);
        let key = self.pick_prop("execute_script", &["script", "code"], "script");
        let mut args = Map::new();
        args.insert(key, json!(wrapped));
        let res = self.call_tool("execute_script", Value::Object(args))?;
        if res.is_error {
            return Err(res.text);
        }
        if let Some(js_err) = detect_js_error(&res.text) {
            return Err(js_err);
        }
        let parsed = extract_sentinel_json(&res.text);
        Ok((res.text, parsed))
    }
}

impl Drop for McpClient {
    fn drop(&mut self) {
        let _ = self.sse_shutdown.shutdown(Shutdown::Both);
    }
}

fn id_matches(msg: &Value, expected: u64) -> bool {
    match msg.get("id") {
        Some(Value::Number(n)) => n.as_u64() == Some(expected),
        Some(Value::String(s)) => s.parse::<u64>().ok() == Some(expected),
        _ => false,
    }
}

fn unpack_tool_result(res: &Value) -> ToolResult {
    let is_error = res.get("isError").and_then(Value::as_bool).unwrap_or(false);
    let mut texts = Vec::new();
    let mut images = Vec::new();
    if let Some(arr) = res.get("content").and_then(Value::as_array) {
        for item in arr {
            match item.get("type").and_then(Value::as_str) {
                Some("text") => {
                    if let Some(t) = item.get("text").and_then(Value::as_str) {
                        texts.push(t.to_string());
                    }
                }
                Some("image") => {
                    if let Some(data) = item.get("data").and_then(Value::as_str) {
                        let mime = item.get("mimeType").and_then(Value::as_str).unwrap_or("image/jpeg").to_string();
                        images.push((mime, data.to_string()));
                    }
                }
                _ => {
                    if let Some(t) = item.get("text").and_then(Value::as_str) {
                        texts.push(t.to_string());
                    }
                }
            }
        }
    } else if let Some(s) = res.as_str() {
        texts.push(s.to_string());
    }
    ToolResult { text: texts.join("\n"), images, is_error }
}

fn extract_sentinel_json(stdout: &str) -> Option<Value> {
    for line in stdout.lines().rev() {
        if let Some(rest) = line.trim().strip_prefix(JSON_SENTINEL)
            && let Ok(v) = serde_json::from_str::<Value>(rest.trim())
        {
            return Some(v);
        }
    }
    None
}

fn wrap_js_error_trap(script: &str) -> String {
    format!(
        "try {{\n(function() {{\n{script}\n}})();\n}} catch (__affinity_err) {{\n  console.log({} + ((__affinity_err && (__affinity_err.stack || __affinity_err.message)) || String(__affinity_err)));\n}}\n",
        js_str(JS_ERROR_SENTINEL)
    )
}

fn detect_js_error(stdout: &str) -> Option<String> {
    // 1. Explicit sentinel from our error trap wrapper
    if let Some(idx) = stdout.find(JS_ERROR_SENTINEL) {
        let rest = stdout[idx + JS_ERROR_SENTINEL.len()..].trim();
        return Some(if rest.is_empty() { "JavaScript execution error".into() } else { rest.to_string() });
    }
    // 2. Affinity MCP text-level "ERROR: ..." prefix (even when isError is false)
    let trimmed = stdout.trim();
    if trimmed.starts_with("ERROR:") {
        return Some(trimmed.to_string());
    }
    // 3. Raw uncaught JS exception with stack trace (e.g. SyntaxError / parse errors before wrapper runs)
    static STACK_RE: OnceLock<Regex> = OnceLock::new();
    let stack_re = STACK_RE.get_or_init(|| {
        Regex::new(r"(?m)^(?:[A-Z][A-Za-z0-9_]*Error|Error):\s+.+\r?\n\s+at\s+").expect("valid js error regex")
    });
    if let Some(m) = stack_re.find(stdout) {
        return Some(stdout[m.start()..].trim().to_string());
    }
    // 4. Standalone top-level JS error (e.g. SyntaxError with no stack lines)
    for prefix in [
        "SyntaxError:",
        "ReferenceError:",
        "TypeError:",
        "RangeError:",
        "URIError:",
        "EvalError:",
        "InternalError:",
        "Error:",
    ] {
        if trimmed.starts_with(prefix) {
            return Some(trimmed.to_string());
        }
    }
    None
}

/// Single-pass non-recursive `{{KEY}}` substitution so a value containing `{{OTHER}}` is never re-expanded.
fn substitute_template(input: &str, vars: &BTreeMap<String, String>) -> String {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(start) = rest.find("{{") {
        out.push_str(&rest[..start]);
        let after_open = &rest[start + 2..];
        if let Some(end) = after_open.find("}}") {
            let key = &after_open[..end];
            if !key.contains('{') && let Some(val) = vars.get(key) {
                out.push_str(val);
                rest = &after_open[end + 2..];
                continue;
            }
        }
        out.push_str("{{");
        rest = after_open;
    }
    out.push_str(rest);
    out
}

fn default_io_timeout_or(fallback_secs: u64) -> Duration {
    env_var("AFFINITY_TIMEOUT", "STUDIO_AFFINITY_TIMEOUT")
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|&s| (1..=3600).contains(&s))
        .map_or(Duration::from_secs(fallback_secs), Duration::from_secs)
}

fn default_io_timeout() -> Duration {
    default_io_timeout_or(180)
}

fn connect_with_timeout(io_timeout: Duration) -> Result<McpClient, (String, Option<String>)> {
    let url = configured_mcp_url().map_err(|e| (e, Some(format!("set AFFINITY_MCP={DEFAULT_MCP_URL} (or unset it)"))))?;
    McpClient::connect(url.clone(), Duration::from_secs(5), io_timeout).map_err(|e| map_affinity_error(&e, false))
}

fn connect_default() -> Result<McpClient, (String, Option<String>)> {
    connect_with_timeout(default_io_timeout())
}

fn map_affinity_error(raw: &str, premium: bool) -> (String, Option<String>) {
    let up = raw.to_ascii_uppercase();
    if up.contains("PERMISSION_DENIED") || up.contains("NOT_ALLOWED") {
        let mut fix = String::from(
            "Open Affinity -> Settings -> Model Context Protocol and enable: 'Enable MCP Server', 'Allow filesystem'",
        );
        if premium || up.contains("AI") || up.contains("CANVA") {
            fix.push_str(", and 'Allow Canva AI Studio features' (Canva Premium required for Gen AI)");
        } else {
            fix.push_str(", and (for Gen AI) 'Allow Canva AI Studio features'");
        }
        fix.push_str("; Affinity only allows non-hidden paths inside ~/Desktop.");
        return (format!("Affinity permission denied: {raw}"), Some(fix));
    }
    if raw.contains("failed:") || raw.contains("refused") || raw.contains("timed out waiting for MCP SSE") {
        return (
            raw.to_string(),
            Some("Start Affinity Studio ('affinity launch') and enable Settings -> Model Context Protocol -> Enable MCP Server".into()),
        );
    }
    if premium {
        return (
            raw.to_string(),
            Some("Verify Canva Premium sign-in and Settings -> Model Context Protocol -> Allow Canva AI Studio features".into()),
        );
    }
    (raw.to_string(), None)
}

fn affinity_err(raw: &str, premium: bool) -> Out {
    let (msg, fix) = map_affinity_error(raw, premium);
    Out::error(msg, fix)
}

// ------------------------------------------------------------------ JS builders (verified Affinity 3.3.3 SDK)

fn js_str(s: &str) -> String {
    serde_json::to_string(s).unwrap_or_else(|_| "\"\"".into())
}

fn js_path(p: &Path) -> String {
    js_str(&p.to_string_lossy())
}

fn js_doc_header() -> &'static str {
    "const { Document, NewDocumentOptions, FileExportOptions, FileExportArea, UnitType } = require('/document.js');\n"
}

fn js_create_doc(width: u32, height: u32, dpi: u32) -> String {
    format!(
        "const opts = NewDocumentOptions.createDefault();\n\
         opts.units = UnitType.Pixel;\n\
         opts.width = {width};\n\
         opts.height = {height};\n\
         opts.dpi = {dpi};\n\
         doc = Document.create(opts);\n"
    )
}

fn js_export_and_save(out_path: &Path, preset: &str, af_path: Option<&Path>, extra_png: Option<&Path>) -> String {
    let mut s = String::new();
    if let Some(af) = af_path {
        s.push_str(&format!("doc.saveAs({});\n", js_path(af)));
    }
    s.push_str(&format!(
        "doc.export({}, FileExportOptions.createWithPresetName({}), FileExportArea.createForWholeDocument(), null);\n",
        js_path(out_path),
        js_str(preset)
    ));
    if let Some(png) = extra_png {
        s.push_str(&format!(
            "doc.export({}, FileExportOptions.createWithPresetName(\"PNG\"), FileExportArea.createForWholeDocument(), null);\n",
            js_path(png)
        ));
    }
    s
}

fn js_wrap_doc(body: &str, keep_open: bool) -> String {
    format!(
        "{}const KEEP_OPEN = {};\nlet doc = null;\ntry {{\n{}\n}} finally {{\n  if (doc && !KEEP_OPEN) {{ try {{ doc.close(); }} catch (_) {{}} }}\n}}\n",
        js_doc_header(),
        if keep_open { "true" } else { "false" },
        body.trim_end()
    )
}

fn js_sentinel_log(expr: &str) -> String {
    format!("console.log({} + JSON.stringify({expr}));", js_str(JSON_SENTINEL))
}

fn out_with(summary: impl Into<String>) -> Out {
    Out { summary: Some(summary.into()), ..Out::default() }
}

fn dry_out(action: &str, premium: bool, script: String, outputs: Vec<String>, summary: String) -> Out {
    out_with(summary)
        .field("dry", J::Bool(true))
        .field("action", J::Str(action.into()))
        .field("premium", J::Bool(premium))
        .field("script", J::Str(script))
        .field("outputs", J::Arr(outputs.into_iter().map(J::Str).collect()))
}

// ------------------------------------------------------------------ macOS defaults reader for `status`

fn read_macos_affinity_defaults() -> Value {
    #[cfg(target_os = "macos")]
    {
        let keys = ["EnableMCPServer", "MCPCanvaAI", "MCPFileSystem", "MCPNetwork"];
        let mut map = Map::new();
        for key in keys {
            let out = std::process::Command::new("defaults")
                .args(["read", "com.canva.affinity", key])
                .output();
            let val = match out {
                Ok(o) if o.status.success() => {
                    let s = String::from_utf8_lossy(&o.stdout).trim().to_string();
                    match s.as_str() {
                        "1" | "true" | "YES" => Value::Bool(true),
                        "0" | "false" | "NO" => Value::Bool(false),
                        _ => Value::String(s),
                    }
                }
                _ => Value::Null,
            };
            map.insert(key.to_string(), val);
        }
        Value::Object(map)
    }
    #[cfg(not(target_os = "macos"))]
    {
        Value::Null
    }
}

// ------------------------------------------------------------------ shared option parsing helpers

fn parse_u32_range(flag: &str, raw: &str, lo: u32, hi: u32) -> Result<u32, String> {
    let v: u32 = raw.parse().map_err(|_| format!("{flag} must be an integer in {lo}..={hi}, got '{raw}'"))?;
    if !(lo..=hi).contains(&v) {
        return Err(format!("{flag} must be in {lo}..={hi}, got {v}"));
    }
    Ok(v)
}

fn parse_f64_range(flag: &str, raw: &str, lo: f64, hi: f64) -> Result<f64, String> {
    let v: f64 = raw.parse().map_err(|_| format!("{flag} must be a number in {lo}..={hi}, got '{raw}'"))?;
    if !v.is_finite() || !(lo..=hi).contains(&v) {
        return Err(format!("{flag} must be in {lo}..={hi}, got {raw}"));
    }
    Ok(v)
}

fn parse_bool_token(flag: &str, raw: &str) -> Result<bool, String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" => Ok(false),
        _ => Err(format!("{flag} boolean must be true/false/1/0, got '{raw}'")),
    }
}

fn need_val(flag: &str, it: &mut std::slice::Iter<'_, String>) -> Result<String, String> {
    it.next().cloned().ok_or_else(|| format!("{flag} needs a value"))
}

fn usage(msg: impl Into<String>) -> Out {
    Out {
        exit: Some(2),
        ..Out::error(format!("affinity: {}", msg.into()), Some(format!("affinity <subcommand>; subcommands: {SUBCOMMANDS}")))
    }
}

fn cmd_help() -> Out {
    let subs: Vec<J> = [
        "status", "ping", "launch", "docs", "run", "inspect", "render", "export", "template",
        "library", "macro", "gen-image", "gen-vector", "gen-3d", "edit", "upscale",
        "remove-bg", "select-subject", "decompose", "depth", "colourise", "trace", "enhance",
    ]
    .into_iter()
    .map(|s| J::Str(s.into()))
    .collect();
    out_with("affinity: Affinity Studio 3.3+ MCP client & Gen AI / productivity automation")
        .field("usage", J::Str("affinity <subcommand> [options]".into()))
        .field("subcommands", J::Arr(subs))
        .field("default_url", J::Str(DEFAULT_MCP_URL.into()))
        .field("env", J::Str("AFFINITY_MCP, AFFINITY_TIMEOUT, AFFINITY_STAGE_DIR, AFFINITY_LAUNCH_CMD".into()))
}

// ------------------------------------------------------------------ top-level dispatcher

pub(super) fn run(_ctx: &Ctx, args: &[String]) -> Out {
    let Some((cmd, rest)) = args.split_first() else {
        return cmd_help();
    };
    match cmd.as_str() {
        "help" | "--help" | "-h" => cmd_help(),
        "status" | "ping" => cmd_status(rest),
        "launch" => cmd_launch(rest),
        "docs" => cmd_docs(rest),
        "run" => cmd_run(rest),
        "inspect" => cmd_inspect(rest),
        "render" => cmd_render(rest),
        "export" => cmd_export(rest),
        "template" => cmd_template(rest),
        "library" => cmd_library(rest),
        "macro" => cmd_macro(rest),
        "gen-image" => cmd_gen_image(rest),
        "gen-vector" => cmd_gen_vector(rest),
        "gen-3d" => cmd_gen_3d(rest),
        "edit" => cmd_edit(rest),
        "upscale" => cmd_upscale(rest),
        "remove-bg" => cmd_simple_doc_ai("remove-bg", "doc.removeBackground();", true, rest),
        "select-subject" => cmd_simple_doc_ai("select-subject", "doc.selectSubject();", true, rest),
        "depth" => cmd_simple_doc_ai("depth", "doc.detectDepth();", true, rest),
        "colourise" | "colorise" | "colorize" => cmd_simple_doc_ai("colourise", "doc.colourise();", true, rest),
        "decompose" => cmd_decompose(rest),
        "trace" => cmd_trace(rest),
        "enhance" => cmd_enhance(rest),
        other => usage(format!("unknown subcommand '{other}'")),
    }
}

// ------------------------------------------------------------------ status / ping

fn cmd_status(args: &[String]) -> Out {
    if !args.is_empty() {
        return usage(format!("status takes no arguments (got '{}')", args[0]));
    }
    let url = match configured_mcp_url() {
        Ok(u) => u,
        Err(e) => return Out::error(e, Some(format!("set AFFINITY_MCP={DEFAULT_MCP_URL} (or unset it)"))),
    };
    let settings = read_macos_affinity_defaults();
    let probe_timeout = Duration::from_secs(3);
    match McpClient::connect(url.clone(), probe_timeout, Duration::from_secs(10)) {
        Ok(mut client) => {
            let server_info = client.server_info.clone().unwrap_or(Value::Null);
            let tools = client.tool_names();
            let info_script = format!(
                "const {{ Application }} = require('/application.js');\n\
                 const {{ Document }} = require('/document.js');\n\
                 const docs = (Document.all || []).map(d => ({{ title: d.title || '', path: d.path || '', sessionUuid: d.sessionUuid || '', dpi: d.dpi || 0 }}));\n\
                 {}\n",
                js_sentinel_log("{ version: Application.version || Application.shortVersion || '', shortVersion: Application.shortVersion || '', product: Application.productFullName || '', open_docs: docs }")
            );
            let (app_version, open_docs, script_warn) = match client.execute_script(&info_script) {
                Ok((_, Some(v))) => {
                    let ver = v.get("version").and_then(Value::as_str).unwrap_or("").to_string();
                    let docs = v.get("open_docs").cloned().unwrap_or_else(|| json!([]));
                    (if ver.is_empty() { Value::Null } else { Value::String(ver) }, docs, None)
                }
                Ok(_) => (Value::Null, json!([]), None),
                Err(e) => (Value::Null, json!([]), Some(e)),
            };
            let doc_count = open_docs.as_array().map_or(0, Vec::len);
            let mut out = Out::default();
            if let Some(w) = script_warn {
                let (m, f) = map_affinity_error(&w, false);
                out.warnings.push(Msg { msg: m, fix: f });
            }
            let ver_label = app_version.as_str().map(|s| format!(" v{s}")).unwrap_or_default();
            out.summary = Some(format!("Affinity{ver_label} connected ({} tools, {doc_count} open docs)", tools.len()));
            out.field("connected", J::Bool(true))
                .field("url", J::Str(url.raw))
                .field("server_info", from_value(&server_info))
                .field("app_version", from_value(&app_version))
                .field("open_docs", from_value(&open_docs))
                .field("tools", J::Arr(tools.into_iter().map(J::Str).collect()))
                .field("settings", from_value(&settings))
        }
        Err(e) => {
            let mut out = out_with(format!("Affinity MCP offline at {}", url.raw));
            out.warnings.push(Msg {
                msg: format!("Affinity MCP not reachable at {}: {e}", url.raw),
                fix: Some("run 'affinity launch' or enable Settings -> Model Context Protocol -> Enable MCP Server".into()),
            });
            out.field("connected", J::Bool(false))
                .field("url", J::Str(url.raw))
                .field("server_info", J::Null)
                .field("app_version", J::Null)
                .field("open_docs", J::Arr(Vec::new()))
                .field("tools", J::Arr(Vec::new()))
                .field("settings", from_value(&settings))
        }
    }
}

// ------------------------------------------------------------------ launch

fn cmd_launch(args: &[String]) -> Out {
    let mut wait_secs: u32 = 30;
    let mut it = args.iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "--wait" => match need_val("--wait", &mut it).and_then(|v| parse_u32_range("--wait", &v, 0, 300)) {
                Ok(n) => wait_secs = n,
                Err(e) => return usage(e),
            },
            other => return usage(format!("launch: unknown argument '{other}'")),
        }
    }
    let url = match configured_mcp_url() {
        Ok(u) => u,
        Err(e) => return Out::error(e, Some(format!("set AFFINITY_MCP={DEFAULT_MCP_URL} (or unset it)"))),
    };
    // Already running?
    if let Ok(client) = McpClient::connect(url.clone(), Duration::from_secs(2), Duration::from_secs(5)) {
        return out_with(format!("Affinity MCP already running at {}", url.raw))
            .field("launched", J::Bool(false))
            .field("already_running", J::Bool(true))
            .field("connected", J::Bool(true))
            .field("url", J::Str(url.raw))
            .field("server_info", from_value(&client.server_info.clone().unwrap_or(Value::Null)));
    }
    #[cfg(not(any(target_os = "macos", windows)))]
    {
        let _ = wait_secs;
        return Out::error(
            "affinity launch is only supported on macOS and Windows",
            Some("start Affinity manually and enable Settings -> Model Context Protocol -> Enable MCP Server".into()),
        )
    }
    #[cfg(any(target_os = "macos", windows))]
    {
        #[cfg(target_os = "macos")]
        {
            let app_target = if Path::new("/Applications/Affinity.app").exists() {
                "/Applications/Affinity.app"
            } else {
                "Affinity"
            };
            let spawned = if let Some(custom) = env_var("AFFINITY_LAUNCH_CMD", "STUDIO_AFFINITY_LAUNCH_CMD") {
                std::process::Command::new("sh").args(["-c", &custom]).status()
            } else {
                std::process::Command::new("open").args(["-g", "-a", app_target]).status()
            };
            match spawned {
                Ok(s) if s.success() => {}
                Ok(s) => {
                    return Out::error(
                        format!("failed to launch Affinity (exit {})", s.code().unwrap_or(1)),
                        Some("install Affinity in /Applications/Affinity.app or start it manually".into()),
                    );
                }
                Err(e) => {
                    return Out::error(format!("could not invoke 'open' for Affinity: {e}"), None);
                }
            }
        }
        #[cfg(windows)]
        {
            if let Some(custom) = env_var("AFFINITY_LAUNCH_CMD", "STUDIO_AFFINITY_LAUNCH_CMD") {
                match std::process::Command::new("cmd").args(["/C", &custom]).status() {
                    Ok(s) if s.success() => {}
                    Ok(s) => {
                        return Out::error(
                            format!("failed to launch Affinity (exit {})", s.code().unwrap_or(1)),
                            Some("check AFFINITY_LAUNCH_CMD or start Affinity manually".into()),
                        );
                    }
                    Err(e) => {
                        return Out::error(format!("could not invoke 'cmd' for Affinity: {e}"), None);
                    }
                }
            } else if let Some(exe) = find_windows_affinity_exe() {
                if let Err(e) = std::process::Command::new(&exe)
                    .stdin(std::process::Stdio::null())
                    .stdout(std::process::Stdio::null())
                    .stderr(std::process::Stdio::null())
                    .spawn()
                {
                    return Out::error(
                        format!("could not launch Affinity ({}): {e}", exe.display()),
                        Some("start Affinity manually or set AFFINITY_LAUNCH_CMD".into()),
                    );
                }
            } else {
                return Out::error(
                    "could not find Affinity.exe on Windows",
                    Some("install Affinity, set AFFINITY_LAUNCH_CMD, or start Affinity manually and enable Settings -> Model Context Protocol -> Enable MCP Server".into()),
                );
            }
        }
        let deadline = Instant::now() + Duration::from_secs(u64::from(wait_secs));
        loop {
            if let Ok(client) = McpClient::connect(url.clone(), Duration::from_secs(2), Duration::from_secs(5)) {
                return out_with(format!("Affinity launched and MCP connected at {}", url.raw))
                    .field("launched", J::Bool(true))
                    .field("already_running", J::Bool(false))
                    .field("connected", J::Bool(true))
                    .field("url", J::Str(url.raw))
                    .field("server_info", from_value(&client.server_info.clone().unwrap_or(Value::Null)));
            }
            if Instant::now() >= deadline {
                return Out::error(
                    format!("Affinity launched but MCP server at {} did not respond within {wait_secs}s", url.raw),
                    Some("Open Affinity -> Settings -> Model Context Protocol and enable 'Enable MCP Server'".into()),
                );
            }
            std::thread::sleep(Duration::from_millis(500));
        }
    }
}

#[cfg(windows)]
fn find_windows_affinity_exe() -> Option<PathBuf> {
    let mut candidates = Vec::new();
    if let Some(local) = std::env::var_os("LOCALAPPDATA") {
        let l = PathBuf::from(local);
        candidates.push(l.join("Microsoft").join("WindowsApps").join("Affinity.exe"));
        candidates.push(l.join("Programs").join("Affinity").join("Affinity.exe"));
        candidates.push(l.join("Affinity").join("Affinity").join("Affinity.exe"));
    }
    if let Some(pf) = std::env::var_os("ProgramFiles") {
        let p = PathBuf::from(pf);
        candidates.push(p.join("Affinity").join("Affinity").join("Affinity.exe"));
        candidates.push(p.join("Affinity").join("Affinity.exe"));
    }
    if let Some(path_var) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_var) {
            candidates.push(dir.join("Affinity.exe"));
        }
    }
    candidates.into_iter().find(|p| p.is_file())
}

// ------------------------------------------------------------------ docs

fn cmd_docs(args: &[String]) -> Out {
    let mut list_only = false;
    let mut search: Option<String> = None;
    let mut topic: Option<String> = None;
    let mut it = args.iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "--list" => list_only = true,
            "--search" => match need_val("--search", &mut it) {
                Ok(q) => search = Some(q),
                Err(e) => return usage(e),
            },
            s if s.starts_with('-') => return usage(format!("docs: unknown option '{s}'")),
            _ => {
                if topic.is_some() {
                    return usage("docs takes at most one topic name");
                }
                topic = Some(a.clone());
            }
        }
    }
    if list_only && (search.is_some() || topic.is_some()) {
        return usage("docs: --list cannot be combined with --search or a topic");
    }
    let mut client = match connect_default() {
        Ok(c) => c,
        Err((m, f)) => return Out::error(m, f),
    };
    if let Some(t) = topic {
        if t != "preamble"
            && let Err(e) = client.ensure_preamble()
        {
            return affinity_err(&e, false);
        }
        let key = client.pick_prop("read_sdk_documentation_topic", &["filename", "topic", "name"], "filename");
        let mut map = Map::new();
        map.insert(key, json!(t));
        match client.call_tool("read_sdk_documentation_topic", Value::Object(map)) {
            Ok(res) if !res.is_error && !res.text.trim_start().starts_with("ERROR:") => {
                out_with(format!("SDK doc '{t}' ({} bytes)", res.text.len()))
                    .field("topic", J::Str(t))
                    .field("content", J::Str(res.text))
            }
            Ok(res) => affinity_err(&res.text, false),
            Err(e) => affinity_err(&e, false),
        }
    } else {
        match client.call_tool("list_sdk_documentation", json!({})) {
            Ok(res) if !res.is_error && !res.text.trim_start().starts_with("ERROR:") => {
                let all_topics = parse_doc_topics(&res.text);
                if let Some(q) = search {
                    let low = q.to_ascii_lowercase();
                    let matches: Vec<String> = all_topics.into_iter().filter(|t| t.to_ascii_lowercase().contains(&low)).collect();
                    out_with(format!("{} SDK doc topics matching '{q}'", matches.len()))
                        .field("query", J::Str(q))
                        .field("count", J::Int(matches.len() as i64))
                        .field("topics", J::Arr(matches.into_iter().map(J::Str).collect()))
                } else {
                    out_with(format!("{} SDK doc topics", all_topics.len()))
                        .field("count", J::Int(all_topics.len() as i64))
                        .field("topics", J::Arr(all_topics.into_iter().map(J::Str).collect()))
                }
            }
            Ok(res) => affinity_err(&res.text, false),
            Err(e) => affinity_err(&e, false),
        }
    }
}

fn parse_doc_topics(raw: &str) -> Vec<String> {
    if let Ok(Value::Array(arr)) = serde_json::from_str::<Value>(raw) {
        return arr.into_iter().filter_map(|v| v.as_str().map(String::from)).collect();
    }
    if let Ok(Value::Object(map)) = serde_json::from_str::<Value>(raw)
        && let Some(arr) = map.get("topics").or_else(|| map.get("files")).and_then(Value::as_array)
    {
        return arr.iter().filter_map(|v| v.as_str().map(String::from)).collect();
    }
    raw.split([',', '\n'])
        .map(|l| l.trim().trim_start_matches(['-', '*', ' ']).trim().to_string())
        .filter(|l| !l.is_empty())
        .collect()
}

// ------------------------------------------------------------------ run

fn cmd_run(args: &[String]) -> Out {
    let mut source: Option<String> = None;
    let mut vars: BTreeMap<String, String> = BTreeMap::new();
    let mut stage_files: Vec<PathBuf> = Vec::new();
    let mut outs: Vec<(String, PathBuf)> = Vec::new();
    let mut dry = false;
    let mut it = args.iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "--var" => match need_val("--var", &mut it) {
                Ok(kv) => match kv.split_once('=') {
                    Some((k, v)) if !k.trim().is_empty() => {
                        vars.insert(k.trim().to_string(), v.to_string());
                    }
                    _ => return usage("--var requires KEY=VAL"),
                },
                Err(e) => return usage(e),
            },
            "--stage" => match need_val("--stage", &mut it) {
                Ok(p) => stage_files.push(dir_arg(&p)),
                Err(e) => return usage(e),
            },
            "--out" => match need_val("--out", &mut it) {
                Ok(spec) => match spec.split_once(':') {
                    Some((sn, dst)) if !sn.is_empty() && !dst.is_empty() => outs.push((sn.to_string(), dir_arg(dst))),
                    _ => return usage("--out requires <stage_name>:<dest>"),
                },
                Err(e) => return usage(e),
            },
            "--dry" => dry = true,
            "-" => {
                if source.is_some() {
                    return usage("run takes exactly one script path or '-'");
                }
                source = Some("-".into());
            }
            s if s.starts_with('-') => return usage(format!("run: unknown option '{s}'")),
            _ => {
                if source.is_some() {
                    return usage("run takes exactly one script path or '-'");
                }
                source = Some(a.clone());
            }
        }
    }
    let Some(src) = source else {
        return usage("run requires <script.js> or '-' for stdin");
    };
    let raw_script = if src == "-" {
        let mut s = String::new();
        if let Err(e) = std::io::stdin().read_to_string(&mut s) {
            return Out::error(format!("failed reading script from stdin: {e}"), None);
        }
        s
    } else {
        let p = dir_arg(&src);
        match std::fs::read_to_string(&p) {
            Ok(s) => s,
            Err(e) => return Out::error(format!("cannot read script {}: {e}", p.display()), None),
        }
    };

    // Parse & validate --stage files (support optional alias=path and reject duplicate staged filenames)
    let mut stage_specs: Vec<(String, PathBuf)> = Vec::with_capacity(stage_files.len());
    let mut seen_stage_names: HashSet<String> = HashSet::new();
    for raw_spec in &stage_files {
        let raw_str = raw_spec.to_string_lossy();
        let (target_name, src_path) = if !raw_spec.exists()
            && let Some((alias, path_part)) = raw_str.split_once('=')
            && !alias.is_empty()
            && !path_part.is_empty()
        {
            if alias.starts_with('.') || alias.contains(['/', '\\', '\0']) || alias.contains("..") {
                return usage(format!("--stage alias '{alias}' must be a plain non-hidden filename"));
            }
            (sanitize_filename(alias), dir_arg(path_part))
        } else {
            let bn = raw_spec
                .file_name()
                .map(|n| sanitize_filename(&n.to_string_lossy()))
                .unwrap_or_else(|| "file".to_string());
            (bn, raw_spec.clone())
        };
        if !seen_stage_names.insert(target_name.clone()) {
            return usage(format!(
                "--stage filename collision: '{target_name}' staged twice (use --stage alias=/path/to/file to disambiguate)"
            ));
        }
        stage_specs.push((target_name, src_path));
    }

    if dry {
        let mut dry_vars = vars.clone();
        dry_vars.insert("DIR".into(), "<STAGE_DIR>".into());
        let rendered = substitute_template(&raw_script, &dry_vars);
        let planned_outs: Vec<String> = outs.iter().map(|(_, d)| full(d).display().to_string()).collect();
        return dry_out("run", false, rendered, planned_outs, format!("dry run: script from {src}"));
    }

    let mut stage = match StageDir::new() {
        Ok(s) => s,
        Err(e) => return Out::error(e, None),
    };
    let mut staged_map = Vec::new();
    for (target_name, f) in &stage_specs {
        match stage.stage_in(f, Some(target_name)) {
            Ok(p) => staged_map.push(p.display().to_string()),
            Err(e) => return Out::error(e, None),
        }
    }
    let mut all_vars = vars;
    // Normalize backslashes to '/' on Windows so {{DIR}} works safely inside JS string literals.
    #[cfg(windows)]
    let dir_val = stage.dir().to_string_lossy().replace('\\', "/");
    #[cfg(not(windows))]
    let dir_val = stage.dir().to_string_lossy().into_owned();
    all_vars.insert("DIR".into(), dir_val);
    let script = substitute_template(&raw_script, &all_vars);
    // Validate requested stage output filenames up front before executing
    let mut staged_outs = Vec::new();
    for (stage_name, dest) in &outs {
        match stage.stage_path(stage_name) {
            Ok(sp) => staged_outs.push((sp, dest.clone())),
            Err(e) => return usage(e),
        }
    }

    let mut client = match connect_default() {
        Ok(c) => c,
        Err((m, f)) => return Out::error(m, f),
    };
    let (stdout, parsed) = match client.execute_script(&script) {
        Ok(r) => r,
        Err(e) => return affinity_err(&e, false),
    };
    let mut copied_outs = Vec::new();
    for (sp, dest) in staged_outs {
        match StageDir::copy_out(&sp, &dest) {
            Ok(p) => copied_outs.push(p.display().to_string()),
            Err(e) => return Out::error(e, None),
        }
    }
    let mut out = out_with(format!("ran {src} ({} output(s))", copied_outs.len()))
        .field("stdout", J::Str(stdout))
        .field("staged", J::Arr(staged_map.into_iter().map(J::Str).collect()))
        .field("outputs", J::Arr(copied_outs.into_iter().map(J::Str).collect()));
    if let Some(p) = parsed {
        out = out.field("result", from_value(&p));
    }
    out
}

// ------------------------------------------------------------------ inspect

fn cmd_inspect(args: &[String]) -> Out {
    if args.len() != 1 || args[0].starts_with('-') {
        return usage("inspect requires <file>");
    }
    let input = dir_arg(&args[0]);
    let mut stage = match StageDir::new() {
        Ok(s) => s,
        Err(e) => return Out::error(e, None),
    };
    let staged_in = match stage.stage_in(&input, None) {
        Ok(p) => p,
        Err(e) => return Out::error(e, None),
    };

    let body = format!(
        "doc = Document.load({});\n\
         function boxObj(b) {{\n\
           if (!b) return null;\n\
           const x = b.left ?? b.x ?? 0;\n\
           const y = b.top ?? b.y ?? 0;\n\
           const w = b.width ?? ((b.right ?? 0) - x);\n\
           const h = b.height ?? ((b.bottom ?? 0) - y);\n\
           return {{ x, y, width: w, height: h }};\n\
         }}\n\
         function walk(node) {{\n\
           const tag = Object.prototype.toString.call(node).slice(8, -1);\n\
           const name = (node.userDescription || node.description || node.defaultDescriptionForDisplay || '').toString();\n\
           let bounds = null;\n\
           try {{ bounds = boxObj(node.spreadBaseBox); }} catch (_) {{}}\n\
           const entry = {{\n\
             name,\n\
             type: tag,\n\
             visible: Boolean(node.isVisible),\n\
             opacity: typeof node.globalOpacity === 'number' ? node.globalOpacity : 1.0,\n\
             bounds\n\
           }};\n\
           if (node.isTextNode) {{\n\
             try {{ entry.text = node.text; }} catch (_) {{ entry.text = ''; }}\n\
           }}\n\
           let kids = [];\n\
           try {{ kids = Array.from(node.children).map(walk); }} catch (_) {{}}\n\
           if (kids.length > 0) entry.children = kids;\n\
           return entry;\n\
         }}\n\
         const spreads = Array.from(doc.spreads).map((sp, idx) => {{\n\
           let ext = null;\n\
           try {{ ext = boxObj(sp.getSpreadExtents ? sp.getSpreadExtents() : sp.spreadBaseBox); }} catch (_) {{}}\n\
           return {{ index: idx, width: ext ? ext.width : 0, height: ext ? ext.height : 0, layers: Array.from(sp.children).map(walk) }};\n\
         }});\n\
         const payload = {{ title: doc.title || '', dpi: doc.dpi || 0, spread_count: spreads.length, spreads }};\n\
         {}",
        js_path(&staged_in),
        js_sentinel_log("payload")
    );
    let script = js_wrap_doc(&body, false);

    let mut client = match connect_default() {
        Ok(c) => c,
        Err((m, f)) => return Out::error(m, f),
    };
    let (stdout, parsed) = match client.execute_script(&script) {
        Ok(r) => r,
        Err(e) => return affinity_err(&e, false),
    };
    let Some(doc_val) = parsed else {
        return Out::error(format!("inspect produced no JSON payload (stdout: {})", stdout.trim()), None);
    };
    let spread_count = doc_val.get("spread_count").and_then(Value::as_u64).unwrap_or(0);
    let top_layers: usize = doc_val
        .get("spreads")
        .and_then(Value::as_array)
        .map(|s| s.iter().filter_map(|sp| sp.get("layers").and_then(Value::as_array).map(Vec::len)).sum())
        .unwrap_or(0);
    out_with(format!("{} ({spread_count} spread(s), {top_layers} top-level layer(s))", input.display()))
        .field("file", J::Str(full(&input).display().to_string()))
        .field("document", from_value(&doc_val))
}

// ------------------------------------------------------------------ render

fn cmd_render(args: &[String]) -> Out {
    let mut input: Option<PathBuf> = None;
    let mut out_path: Option<PathBuf> = None;
    let mut spread_idx: u32 = 0;
    let mut use_selection = false;
    let mut spread_set = false;
    let mut dry = false;
    let mut it = args.iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "-o" | "--out" => match need_val(a, &mut it) {
                Ok(p) => out_path = Some(dir_arg(&p)),
                Err(e) => return usage(e),
            },
            "--spread" => match need_val("--spread", &mut it).and_then(|v| parse_u32_range("--spread", &v, 0, 10000)) {
                Ok(n) => {
                    spread_idx = n;
                    spread_set = true;
                }
                Err(e) => return usage(e),
            },
            "--selection" => use_selection = true,
            "--dry" => dry = true,
            s if s.starts_with('-') => return usage(format!("render: unknown option '{s}'")),
            _ => {
                if input.is_some() {
                    return usage("render takes exactly one input file");
                }
                input = Some(dir_arg(a));
            }
        }
    }
    let Some(input) = input else { return usage("render requires <file>") };
    let Some(out_path) = out_path else { return usage("render requires -o <out.jpg>") };
    if spread_set && use_selection {
        return usage("render: --spread and --selection are mutually exclusive");
    }

    let tool_name = if use_selection { "render_selection" } else { "render_spread" };
    let open_script = |p: &Path| -> String {
        let sel_stmt = if use_selection { "doc.selectAll();\n" } else { "" };
        format!(
            "{}const doc = Document.load({});\n{sel_stmt}{}\n",
            js_doc_header(),
            js_path(p),
            js_sentinel_log("{ sessionUuid: doc.sessionUuid, spreadCount: Array.from(doc.spreads).length }")
        )
    };
    if dry {
        let script = format!("// 1) open\n{}\n// 2) MCP tool: {tool_name}\n// 3) close document by sessionUuid\n", open_script(Path::new("<STAGE_DIR>/input")));
        return dry_out(
            "render",
            false,
            script,
            vec![full(&out_path).display().to_string()],
            format!("dry run: render {} -> {}", input.display(), out_path.display()),
        );
    }

    let mut stage = match StageDir::new() {
        Ok(s) => s,
        Err(e) => return Out::error(e, None),
    };
    let staged_in = match stage.stage_in(&input, None) {
        Ok(p) => p,
        Err(e) => return Out::error(e, None),
    };
    let mut client = match connect_default() {
        Ok(c) => c,
        Err((m, f)) => return Out::error(m, f),
    };
    let (_, open_info) = match client.execute_script(&open_script(&staged_in)) {
        Ok(r) => r,
        Err(e) => return affinity_err(&e, false),
    };
    let uuid = open_info
        .as_ref()
        .and_then(|v| v.get("sessionUuid"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    if uuid.is_empty() {
        return Out::error("Affinity did not return a document sessionUuid", None);
    }

    // Build render MCP call args, guaranteeing document close afterwards even on error
    let uuid_key = client.pick_prop(
        tool_name,
        &["document_session_uuid", "documentSessionUuid", "sessionUuid", "documentUuid", "documentId", "document_id"],
        "document_session_uuid",
    );
    let mut rargs = Map::new();
    rargs.insert(uuid_key, json!(uuid));
    if !use_selection {
        let idx_key = client.pick_prop(tool_name, &["spread_index", "spreadIndex", "index"], "spread_index");
        rargs.insert(idx_key, json!(spread_idx));
    }
    let render_res = client.call_tool(tool_name, Value::Object(rargs));

    // Always close the opened doc cleanly
    let close_script = format!(
        "{}for (const d of (Document.all || [])) {{ if (d.sessionUuid === {}) {{ try {{ d.close(); }} catch (_) {{}} }} }}\n",
        js_doc_header(),
        js_str(&uuid)
    );
    let _ = client.execute_script(&close_script);

    let tool_res = match render_res {
        Ok(r) if !r.is_error => r,
        Ok(r) => return affinity_err(&r.text, false),
        Err(e) => return affinity_err(&e, false),
    };
    let (mime, b64) = if let Some((m, d)) = tool_res.images.into_iter().next() {
        (m, d)
    } else if !tool_res.text.trim().is_empty() {
        // Some servers return JSON {"data": "<b64>"} or raw base64 in text content
        if let Ok(v) = serde_json::from_str::<Value>(&tool_res.text)
            && let Some(d) = v.get("data").or_else(|| v.get("image")).and_then(Value::as_str)
        {
            (v.get("mimeType").and_then(Value::as_str).unwrap_or("image/jpeg").to_string(), d.to_string())
        } else {
            ("image/jpeg".to_string(), tool_res.text.trim().to_string())
        }
    } else {
        return Out::error(format!("{tool_name} returned no image data"), None);
    };
    let bytes = match decode_base64(&b64) {
        Ok(b) if !b.is_empty() => b,
        Ok(_) => return Out::error(format!("{tool_name} returned empty image data"), None),
        Err(e) => return Out::error(format!("failed decoding rendered image base64: {e}"), None),
    };
    let saved = match write_bytes_atomic(&out_path, &bytes) {
        Ok(p) => p,
        Err(e) => return Out::error(e, None),
    };
    out_with(format!("rendered {} ({} bytes) -> {}", tool_name, bytes.len(), saved.display()))
        .field("out", J::Str(saved.display().to_string()))
        .field("bytes", J::Int(bytes.len() as i64))
        .field("mime_type", J::Str(mime))
        .field("mode", J::Str(if use_selection { "selection".into() } else { format!("spread:{spread_idx}") }))
}

// ------------------------------------------------------------------ export

fn cmd_export(args: &[String]) -> Out {
    let mut input: Option<PathBuf> = None;
    let mut out_path: Option<PathBuf> = None;
    let mut format: Option<String> = None;
    let mut preset: Option<String> = None;
    let mut layers = false;
    let mut keep_open = false;
    let mut dry = false;
    let mut it = args.iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "-o" | "--out" => match need_val(a, &mut it) {
                Ok(p) => out_path = Some(dir_arg(&p)),
                Err(e) => return usage(e),
            },
            "--format" => match need_val("--format", &mut it) {
                Ok(f) => format = Some(f),
                Err(e) => return usage(e),
            },
            "--preset" => match need_val("--preset", &mut it) {
                Ok(p) => preset = Some(p),
                Err(e) => return usage(e),
            },
            "--layers" => layers = true,
            "--keep-open" => keep_open = true,
            "--dry" => dry = true,
            s if s.starts_with('-') => return usage(format!("export: unknown option '{s}'")),
            _ => {
                if input.is_some() {
                    return usage("export takes exactly one input file");
                }
                input = Some(dir_arg(a));
            }
        }
    }
    let Some(input) = input else { return usage("export requires <file>") };
    let Some(out_path) = out_path else { return usage("export requires -o <out>") };
    let (preset_name, ext) = match resolve_preset(format.as_deref(), preset.as_deref(), if layers { None } else { Some(&out_path) }, "png") {
        Ok(r) => r,
        Err(e) => return usage(e),
    };

    if layers {
        return run_layer_export("export", false, &input, &out_path, &preset_name, &ext, None, None, keep_open, dry);
    }

    let make_script = |in_p: &Path, out_p: &Path| -> String {
        let body = format!(
            "doc = Document.load({});\n{}\n{}",
            js_path(in_p),
            js_export_and_save(out_p, &preset_name, None, None),
            js_sentinel_log("{ exported: true }")
        );
        js_wrap_doc(&body, keep_open)
    };
    if dry {
        let script = make_script(Path::new("<STAGE_DIR>/input"), Path::new(&format!("<STAGE_DIR>/out.{ext}")));
        return dry_out(
            "export",
            false,
            script,
            vec![full(&out_path).display().to_string()],
            format!("dry run: export {} as {preset_name} -> {}", input.display(), out_path.display()),
        );
    }
    let mut stage = match StageDir::new() {
        Ok(s) => s,
        Err(e) => return Out::error(e, None),
    };
    let staged_in = match stage.stage_in(&input, None) {
        Ok(p) => p,
        Err(e) => return Out::error(e, None),
    };
    let staged_out = match stage.stage_path(&format!("export_out.{ext}")) {
        Ok(p) => p,
        Err(e) => return Out::error(e, None),
    };
    let script = make_script(&staged_in, &staged_out);
    let mut client = match connect_default() {
        Ok(c) => c,
        Err((m, f)) => return Out::error(m, f),
    };
    if let Err(e) = client.execute_script(&script) {
        return affinity_err(&e, false);
    }
    if keep_open {
        let _ = stage.keep();
    }
    let saved = match StageDir::copy_out(&staged_out, &out_path) {
        Ok(p) => p,
        Err(e) => return copy_err_with_keep(&mut stage, keep_open, e),
    };
    let out = out_with(format!("exported {} ({preset_name}) -> {}", input.display(), saved.display()))
        .field("out", J::Str(saved.display().to_string()))
        .field("preset", J::Str(preset_name));
    finish_stage(&mut stage, keep_open, out)
}

#[allow(clippy::too_many_arguments)]
fn run_layer_export(
    action: &str,
    premium: bool,
    input: &Path,
    out_dir: &Path,
    preset_name: &str,
    ext: &str,
    pre_op_js: Option<&str>,
    af_out: Option<&Path>,
    keep_open: bool,
    dry: bool,
) -> Out {
    let make_script = |in_p: &Path, stage_dir: &Path, af_staged: Option<&Path>| -> String {
        let mut body = format!("doc = Document.load({});\n", js_path(in_p));
        if let Some(op) = pre_op_js {
            body.push_str("doc.selectAll();\n");
            body.push_str(op);
            body.push('\n');
        }
        if let Some(af) = af_staged {
            body.push_str(&format!("doc.saveAs({});\n", js_path(af)));
        }
        body.push_str(&format!(
            "const layers = Array.from(doc.currentSpread.children);\n\
             const origVis = layers.map(l => Boolean(l.isVisible));\n\
             const exported = [];\n\
             const stageDir = {};\n\
             const preset = {};\n\
             const ext = {};\n\
             function slugify(s) {{\n\
               const t = (s || 'layer').toLowerCase().replace(/[^a-z0-9]+/g, '_').replace(/^_+|_+$/g, '');\n\
               return t.length ? t.slice(0, 40) : 'layer';\n\
             }}\n\
             try {{\n\
               for (let i = 0; i < layers.length; i++) {{\n\
                 for (let j = 0; j < layers.length; j++) {{ doc.setVisible(j === i, layers[j]); }}\n\
                 const l = layers[i];\n\
                 const name = (l.userDescription || l.description || l.defaultDescriptionForDisplay || ('layer_' + (i + 1))).toString();\n\
                 const tag = Object.prototype.toString.call(l).slice(8, -1);\n\
                 const fname = 'layer_' + String(i + 1).padStart(2, '0') + '_' + slugify(name) + '.' + ext;\n\
                 const fpath = stageDir + '/' + fname;\n\
                 doc.export(fpath, FileExportOptions.createWithPresetName(preset), FileExportArea.createForWholeDocument(), null);\n\
                 exported.push({{ index: i + 1, name, type: tag, file: fname }});\n\
               }}\n\
             }} finally {{\n\
               for (let j = 0; j < layers.length; j++) {{ try {{ doc.setVisible(origVis[j], layers[j]); }} catch (_) {{}} }}\n\
             }}\n\
             {}",
            js_path(stage_dir),
            js_str(preset_name),
            js_str(ext),
            js_sentinel_log("{ layers: exported }")
        ));
        js_wrap_doc(&body, keep_open)
    };

    if dry {
        let af_dry = af_out.map(|_| Path::new("<STAGE_DIR>/out.af"));
        let script = make_script(Path::new("<STAGE_DIR>/input"), Path::new("<STAGE_DIR>"), af_dry);
        let mut planned = vec![full(out_dir).display().to_string(), full(&out_dir.join("manifest.json")).display().to_string()];
        if let Some(af) = af_out {
            planned.push(full(af).display().to_string());
        }
        return dry_out(
            action,
            premium,
            script,
            planned,
            format!("dry run: {action} {} -> {}/", input.display(), out_dir.display()),
        );
    }

    let mut stage = match StageDir::new() {
        Ok(s) => s,
        Err(e) => return Out::error(e, None),
    };
    let staged_in = match stage.stage_in(input, None) {
        Ok(p) => p,
        Err(e) => return Out::error(e, None),
    };
    let staged_af = match af_out {
        Some(_) => match stage.stage_path("out.af") {
            Ok(p) => Some(p),
            Err(e) => return Out::error(e, None),
        },
        None => None,
    };
    let script = make_script(&staged_in, stage.dir(), staged_af.as_deref());
    let mut client = match connect_default() {
        Ok(c) => c,
        Err((m, f)) => return Out::error(m, f),
    };
    let (stdout, parsed) = match client.execute_script(&script) {
        Ok(r) => r,
        Err(e) => return affinity_err(&e, premium),
    };
    if keep_open {
        let _ = stage.keep();
    }
    let Some(layers_arr) = parsed.as_ref().and_then(|v| v.get("layers")).and_then(Value::as_array) else {
        return copy_err_with_keep(&mut stage, keep_open, format!("{action} produced no layer list (stdout: {})", stdout.trim()));
    };

    let abs_dir = full(out_dir);
    if let Err(e) = std::fs::create_dir_all(&abs_dir) {
        return copy_err_with_keep(&mut stage, keep_open, format!("cannot create output directory {}: {e}", abs_dir.display()));
    }
    let mut manifest_layers = Vec::new();
    for item in layers_arr {
        let Some(fname) = item.get("file").and_then(Value::as_str) else { continue };
        let staged_file = match stage.stage_path(fname) {
            Ok(p) => p,
            Err(e) => return copy_err_with_keep(&mut stage, keep_open, e),
        };
        let dest_file = abs_dir.join(fname);
        let copied = match StageDir::copy_out(&staged_file, &dest_file) {
            Ok(p) => p,
            Err(e) => return copy_err_with_keep(&mut stage, keep_open, e),
        };
        let mut entry = item.clone();
        if let Some(obj) = entry.as_object_mut() {
            obj.insert("path".into(), json!(copied.display().to_string()));
        }
        manifest_layers.push(entry);
    }
    let saved_af = match (staged_af, af_out) {
        (Some(sp), Some(dest)) => match StageDir::copy_out(&sp, dest) {
            Ok(p) => Some(p.display().to_string()),
            Err(e) => return copy_err_with_keep(&mut stage, keep_open, e),
        },
        _ => None,
    };

    let manifest = json!({
        "action": action,
        "source": full(input).display().to_string(),
        "preset": preset_name,
        "count": manifest_layers.len(),
        "af": saved_af,
        "layers": manifest_layers,
    });
    let manifest_path = abs_dir.join("manifest.json");
    let manifest_bytes = serde_json::to_vec_pretty(&manifest).unwrap_or_default();
    let saved_manifest = match write_bytes_atomic(&manifest_path, &manifest_bytes) {
        Ok(p) => p,
        Err(e) => return copy_err_with_keep(&mut stage, keep_open, e),
    };
    let mut out = out_with(format!("{action}: {} layer(s) exported to {}", manifest_layers.len(), abs_dir.display()))
        .field("out_dir", J::Str(abs_dir.display().to_string()))
        .field("manifest", J::Str(saved_manifest.display().to_string()))
        .field("count", J::Int(manifest_layers.len() as i64))
        .field("layers", from_value(&Value::Array(manifest_layers)));
    if let Some(af) = saved_af {
        out = out.field("af", J::Str(af));
    }
    finish_stage(&mut stage, keep_open, out)
}

// ------------------------------------------------------------------ template (single + --batch)

struct TemplateVariant {
    name: String,
    out: PathBuf,
    af: Option<PathBuf>,
    preset: String,
    ext: String,
    sets: Vec<(String, String)>,
    replace_imgs: Vec<(String, PathBuf)>,
}

fn cmd_template(args: &[String]) -> Out {
    let mut input: Option<PathBuf> = None;
    let mut out_path: Option<PathBuf> = None;
    let mut af_path: Option<PathBuf> = None;
    let mut format: Option<String> = None;
    let mut preset: Option<String> = None;
    let mut sets: Vec<(String, String)> = Vec::new();
    let mut replace_imgs: Vec<(String, PathBuf)> = Vec::new();
    let mut batch_file: Option<PathBuf> = None;
    let mut keep_open = false;
    let mut dry = false;
    let mut it = args.iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "--set" => match need_val("--set", &mut it) {
                Ok(kv) => match kv.split_once('=') {
                    Some((k, v)) if !k.is_empty() => sets.push((k.to_string(), v.to_string())),
                    _ => return usage("--set requires LayerName=Text"),
                },
                Err(e) => return usage(e),
            },
            "--replace-img" => match need_val("--replace-img", &mut it) {
                Ok(kv) => match kv.split_once('=') {
                    Some((k, p)) if !k.is_empty() && !p.is_empty() => replace_imgs.push((k.to_string(), dir_arg(p))),
                    _ => return usage("--replace-img requires LayerName=/path/img"),
                },
                Err(e) => return usage(e),
            },
            "--batch" => match need_val("--batch", &mut it) {
                Ok(p) => batch_file = Some(dir_arg(&p)),
                Err(e) => return usage(e),
            },
            "-o" | "--out" => match need_val(a, &mut it) {
                Ok(p) => out_path = Some(dir_arg(&p)),
                Err(e) => return usage(e),
            },
            "--af" => match need_val("--af", &mut it) {
                Ok(p) => af_path = Some(dir_arg(&p)),
                Err(e) => return usage(e),
            },
            "--format" => match need_val("--format", &mut it) {
                Ok(f) => format = Some(f),
                Err(e) => return usage(e),
            },
            "--preset" => match need_val("--preset", &mut it) {
                Ok(p) => preset = Some(p),
                Err(e) => return usage(e),
            },
            "--keep-open" => keep_open = true,
            "--dry" => dry = true,
            s if s.starts_with('-') => return usage(format!("template: unknown option '{s}'")),
            _ => {
                if input.is_some() {
                    return usage("template takes exactly one template file (.af)");
                }
                input = Some(dir_arg(a));
            }
        }
    }
    let Some(input) = input else { return usage("template requires <file.af>") };
    if batch_file.is_none() && sets.is_empty() && replace_imgs.is_empty() {
        return usage("template requires at least one --set, --replace-img, or --batch <variants.json>");
    }

    let variants: Vec<TemplateVariant> = if let Some(bf) = &batch_file {
        let raw = match std::fs::read_to_string(bf) {
            Ok(s) => s,
            Err(e) => return Out::error(format!("cannot read batch file {}: {e}", bf.display()), None),
        };
        let arr: Vec<Value> = match serde_json::from_str::<Value>(&raw) {
            Ok(Value::Array(a)) if !a.is_empty() => a,
            Ok(Value::Array(_)) => return usage("batch variants JSON array is empty"),
            Ok(_) => return usage("batch file must be a JSON array of variant objects"),
            Err(e) => return Out::error(format!("invalid batch JSON {}: {e}", bf.display()), None),
        };
        let mut list = Vec::with_capacity(arr.len());
        for (idx, v) in arr.iter().enumerate() {
            let Some(obj) = v.as_object() else {
                return usage(format!("batch variant #{idx} must be a JSON object"));
            };
            let name = obj
                .get("name")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map_or_else(|| format!("variant_{:02}", idx + 1), String::from);
            let v_fmt = obj.get("format").and_then(Value::as_str).or(format.as_deref());
            let v_preset = obj.get("preset").and_then(Value::as_str).or(preset.as_deref());
            let explicit_out = obj.get("out").and_then(Value::as_str).map(dir_arg);
            let (p_name, ext) = match resolve_preset(v_fmt, v_preset, explicit_out.as_deref(), "png") {
                Ok(r) => r,
                Err(e) => return usage(e),
            };
            let dest = match (explicit_out, &out_path) {
                (Some(o), _) => o,
                (None, Some(dir)) => dir.join(format!("{}.{ext}", sanitize_filename(&name))),
                (None, None) => return usage(format!("batch variant '{name}' needs 'out' or CLI -o <out_dir>")),
            };
            let v_af = obj.get("af").and_then(Value::as_str).map(dir_arg);
            let mut v_sets = sets.clone();
            if let Some(m) = obj.get("set").and_then(Value::as_object) {
                for (k, val) in m {
                    let s = match val {
                        Value::String(s) => s.clone(),
                        other => other.to_string(),
                    };
                    v_sets.push((k.clone(), s));
                }
            }
            let mut v_imgs = replace_imgs.clone();
            if let Some(m) = obj.get("replace_img").and_then(Value::as_object) {
                for (k, val) in m {
                    let Some(p) = val.as_str() else {
                        return usage(format!("batch variant '{name}' replace_img['{k}'] must be a path string"));
                    };
                    v_imgs.push((k.clone(), dir_arg(p)));
                }
            }
            list.push(TemplateVariant { name, out: dest, af: v_af, preset: p_name, ext, sets: v_sets, replace_imgs: v_imgs });
        }
        list
    } else {
        let Some(o) = out_path.clone() else { return usage("template requires -o <out>") };
        let (p_name, ext) = match resolve_preset(format.as_deref(), preset.as_deref(), Some(&o), "png") {
            Ok(r) => r,
            Err(e) => return usage(e),
        };
        vec![TemplateVariant {
            name: "single".into(),
            out: o,
            af: af_path.clone(),
            preset: p_name,
            ext,
            sets,
            replace_imgs,
        }]
    };

    let build_template_script = |tpl_path: &Path, jobs_json: &str| -> String {
        format!(
            "{}const {{ DocumentApi }} = require('affinity:dom');\n\
             const {{ DocumentCommandApi }} = require('affinity:commands');\n\
             const {{ RasterFormat, RasterObjectApi }} = require('affinity:raster');\n\
             const {{ BitmapFill }} = require('/fills.js');\n\
             const {{ Bitmap }} = require('/rasterobject.js');\n\
             const KEEP_OPEN = {};\n\
             const TEMPLATE_PATH = {};\n\
             const JOBS = {jobs_json};\n\
             function findByName(doc, target) {{\n\
               const matches = [];\n\
               function walk(node) {{\n\
                 const n1 = node.userDescription || '';\n\
                 const n2 = node.description || '';\n\
                 if (n1 === target || n2 === target) matches.push(node);\n\
                 for (const child of Array.from(node.children)) walk(child);\n\
               }}\n\
               for (const sp of Array.from(doc.spreads)) {{\n\
                 for (const child of Array.from(sp.children)) walk(child);\n\
               }}\n\
               return matches;\n\
             }}\n\
             const results = [];\n\
             for (let idx = 0; idx < JOBS.length; idx++) {{\n\
               const job = JOBS[idx];\n\
               let doc = null;\n\
               const updated_text = [];\n\
               const replaced_images = [];\n\
               const missing_layers = [];\n\
               try {{\n\
                 doc = Document.load(TEMPLATE_PATH);\n\
                 for (const [layerName, newText] of job.sets) {{\n\
                   const nodes = findByName(doc, layerName);\n\
                   if (nodes.length === 0) {{ missing_layers.push(layerName); continue; }}\n\
                   for (const n of nodes) {{\n\
                     if (n.isTextNode) {{ n.setText(newText); updated_text.push(layerName); }}\n\
                     else {{ missing_layers.push(layerName + ' (not a text node)'); }}\n\
                   }}\n\
                 }}\n\
                 for (const [layerName, imgPath] of job.replace_imgs) {{\n\
                   const nodes = findByName(doc, layerName);\n\
                   if (nodes.length === 0) {{ missing_layers.push(layerName); continue; }}\n\
                   for (const n of nodes) {{\n\
                     let hasFillDesc = false;\n\
                     try {{ hasFillDesc = Boolean(n.bitmapBrushFillDescriptor); }} catch (_) {{}}\n\
                     const isImageNode = Boolean(n.isImageNode || (n.constructor && n.constructor.name === 'ImageNode') || hasFillDesc);\n\
                     const isRasterNode = Boolean(n.isRasterNode || (n.constructor && n.constructor.name === 'RasterNode'));\n\
                     if (isImageNode) {{\n\
                       const bm = Bitmap.loadFromFile(imgPath);\n\
                       const bf = BitmapFill.create(bm);\n\
                       const newFd = n.bitmapBrushFillDescriptor.cloneWithNewFill(bf);\n\
                       doc.setBrushFillDescriptor(newFd, n);\n\
                       replaced_images.push(layerName);\n\
                     }} else if (isRasterNode) {{\n\
                       const bm = RasterObjectApi.loadBitmapFromFile(imgPath, RasterFormat.RGBA8);\n\
                       try {{\n\
                         const cmd = DocumentCommandApi.createReplaceBitmapCommand(n.selfSelection.handle, bm);\n\
                         DocumentApi.executeCommand(doc.handle, cmd, false);\n\
                         replaced_images.push(layerName);\n\
                       }} finally {{ try {{ RasterObjectApi.dispose(bm); }} catch (_) {{}} }}\n\
                     }} else {{\n\
                       const tag = Object.prototype.toString.call(n).slice(8, -1);\n\
                       throw new Error('Layer ' + JSON.stringify(layerName) + ' is ' + tag + '; --replace-img only supports ImageNode or RasterNode');\n\
                     }}\n\
                   }}\n\
                 }}\n\
                 if (job.af) doc.saveAs(job.af);\n\
                 doc.export(job.out, FileExportOptions.createWithPresetName(job.preset), FileExportArea.createForWholeDocument(), null);\n\
                 results.push({{ name: job.name, updated_text, replaced_images, missing_layers }});\n\
               }} finally {{\n\
                 const keepThis = KEEP_OPEN && idx === JOBS.length - 1;\n\
                 if (doc && !keepThis) {{ try {{ doc.close(); }} catch (_) {{}} }}\n\
               }}\n\
             }}\n\
             {}\n",
            js_doc_header(),
            if keep_open { "true" } else { "false" },
            js_path(tpl_path),
            js_sentinel_log("{ variants: results }")
        )
    };

    if dry {
        let mut dry_jobs = Vec::new();
        let mut planned_outs = Vec::new();
        for (i, v) in variants.iter().enumerate() {
            let sets_v: Vec<Value> = v.sets.iter().map(|(k, t)| json!([k, t])).collect();
            let imgs_v: Vec<Value> = v.replace_imgs.iter().enumerate().map(|(j, (k, _))| json!([k, format!("<STAGE_DIR>/img_{i}_{j}")])).collect();
            let out_s = format!("<STAGE_DIR>/variant_{i:02}.{}", v.ext);
            let af_s = v.af.as_ref().map(|_| format!("<STAGE_DIR>/variant_{i:02}.af"));
            planned_outs.push(full(&v.out).display().to_string());
            if let Some(af) = &v.af {
                planned_outs.push(full(af).display().to_string());
            }
            dry_jobs.push(json!({ "name": v.name, "out": out_s, "af": af_s, "preset": v.preset, "sets": sets_v, "replace_imgs": imgs_v }));
        }
        let script = build_template_script(Path::new("<STAGE_DIR>/template.af"), &serde_json::to_string(&dry_jobs).unwrap_or_default());
        return dry_out(
            "template",
            false,
            script,
            planned_outs,
            format!("dry run: template {} ({} variant(s))", input.display(), variants.len()),
        );
    }

    let mut stage = match StageDir::new() {
        Ok(s) => s,
        Err(e) => return Out::error(e, None),
    };
    let staged_tpl = match stage.stage_in(&input, None) {
        Ok(p) => p,
        Err(e) => return Out::error(e, None),
    };
    // Stage each unique replacement image once
    struct CopyPlanItem {
        staged_out: PathBuf,
        dest_out: PathBuf,
        af: Option<(PathBuf, PathBuf)>,
        name: String,
    }
    let mut staged_imgs: HashMap<PathBuf, PathBuf> = HashMap::new();
    let mut jobs = Vec::with_capacity(variants.len());
    let mut copy_plan: Vec<CopyPlanItem> = Vec::with_capacity(variants.len());
    for (i, v) in variants.iter().enumerate() {
        let mut job_imgs = Vec::new();
        for (layer, img_src) in &v.replace_imgs {
            let abs = full(img_src);
            let sp = if let Some(existing) = staged_imgs.get(&abs) {
                existing.clone()
            } else {
                let p = match stage.stage_in(&abs, None) {
                    Ok(p) => p,
                    Err(e) => return Out::error(e, None),
                };
                staged_imgs.insert(abs, p.clone());
                p
            };
            job_imgs.push(json!([layer, sp.to_string_lossy()]));
        }
        let staged_out = match stage.stage_path(&format!("variant_{i:02}.{}", v.ext)) {
            Ok(p) => p,
            Err(e) => return Out::error(e, None),
        };
        let staged_af = match &v.af {
            Some(dest_af) => match stage.stage_path(&format!("variant_{i:02}.af")) {
                Ok(p) => Some((p, dest_af.clone())),
                Err(e) => return Out::error(e, None),
            },
            None => None,
        };
        jobs.push(json!({
            "name": v.name,
            "out": staged_out.to_string_lossy(),
            "af": staged_af.as_ref().map(|(p, _)| p.to_string_lossy().into_owned()),
            "preset": v.preset,
            "sets": v.sets.iter().map(|(k, t)| json!([k, t])).collect::<Vec<_>>(),
            "replace_imgs": job_imgs,
        }));
        copy_plan.push(CopyPlanItem { staged_out, dest_out: v.out.clone(), af: staged_af, name: v.name.clone() });
    }

    let script = build_template_script(&staged_tpl, &serde_json::to_string(&jobs).unwrap_or_default());
    let mut client = match connect_default() {
        Ok(c) => c,
        Err((m, f)) => return Out::error(m, f),
    };
    let (_, parsed) = match client.execute_script(&script) {
        Ok(r) => r,
        Err(e) => return affinity_err(&e, false),
    };
    if keep_open {
        let _ = stage.keep();
    }

    let mut out = Out::default();
    let mut rows = Vec::new();
    let variant_reports = parsed.as_ref().and_then(|v| v.get("variants")).and_then(Value::as_array);
    for (i, item) in copy_plan.into_iter().enumerate() {
        let CopyPlanItem { staged_out: sp_out, dest_out, af: af_pair, name: vname } = item;
        let copied_out = match StageDir::copy_out(&sp_out, &dest_out) {
            Ok(p) => p,
            Err(e) => return copy_err_with_keep(&mut stage, keep_open, e),
        };
        let copied_af = match af_pair {
            Some((sp_af, dest_af)) => match StageDir::copy_out(&sp_af, &dest_af) {
                Ok(p) => Some(p.display().to_string()),
                Err(e) => return copy_err_with_keep(&mut stage, keep_open, e),
            },
            None => None,
        };
        let rep = variant_reports.and_then(|a| a.get(i));
        let missing: Vec<String> = rep
            .and_then(|r| r.get("missing_layers"))
            .and_then(Value::as_array)
            .map(|a| a.iter().filter_map(|x| x.as_str().map(String::from)).collect())
            .unwrap_or_default();
        if !missing.is_empty() {
            out.warnings.push(Msg {
                msg: format!("template variant '{vname}': layer(s) not found: {}", missing.join(", ")),
                fix: Some("run 'affinity inspect <file.af>' to see exact layer names".into()),
            });
        }
        rows.push(json!({
            "name": vname,
            "out": copied_out.display().to_string(),
            "af": copied_af,
            "updated_text": rep.and_then(|r| r.get("updated_text")).cloned().unwrap_or_else(|| json!([])),
            "replaced_images": rep.and_then(|r| r.get("replaced_images")).cloned().unwrap_or_else(|| json!([])),
            "missing_layers": missing,
        }));
    }
    out.summary = Some(format!("rendered {} template variant(s) from {}", rows.len(), input.display()));
    let mut out = out.field("variants", from_value(&Value::Array(rows.clone())));
    if rows.len() == 1
        && let Some(o) = rows[0].get("out").and_then(Value::as_str)
    {
        out = out.field("out", J::Str(o.to_string()));
    }
    finish_stage(&mut stage, keep_open, out)
}

// ------------------------------------------------------------------ library

fn cmd_library(args: &[String]) -> Out {
    let Some((sub, rest)) = args.split_first() else {
        return usage("library requires: list | read <title> | save <title> (<script.js> | -) [--desc \"...\"]");
    };
    let mut client = match connect_default() {
        Ok(c) => c,
        Err((m, f)) => return Out::error(m, f),
    };
    match sub.as_str() {
        "list" => {
            if !rest.is_empty() {
                return usage("library list takes no arguments");
            }
            match client.call_tool("list_library_scripts", json!({})) {
                Ok(res) if !res.is_error => {
                    let scripts = parse_doc_topics(&res.text);
                    out_with(format!("{} library script(s)", scripts.len()))
                        .field("count", J::Int(scripts.len() as i64))
                        .field("scripts", J::Arr(scripts.into_iter().map(J::Str).collect()))
                        .field("raw", J::Str(res.text))
                }
                Ok(res) => affinity_err(&res.text, false),
                Err(e) => affinity_err(&e, false),
            }
        }
        "read" => {
            if rest.len() != 1 {
                return usage("library read requires <title>");
            }
            let title = &rest[0];
            let key = client.pick_prop("read_library_script", &["title", "name", "scriptName"], "title");
            let mut map = Map::new();
            map.insert(key, json!(title));
            match client.call_tool("read_library_script", Value::Object(map)) {
                Ok(res) if !res.is_error => {
                    out_with(format!("library script '{title}' ({} bytes)", res.text.len()))
                        .field("title", J::Str(title.clone()))
                        .field("script", J::Str(res.text))
                }
                Ok(res) => affinity_err(&res.text, false),
                Err(e) => affinity_err(&e, false),
            }
        }
        "save" => {
            let mut desc: Option<String> = None;
            let mut pos = Vec::new();
            let mut it = rest.iter();
            while let Some(a) = it.next() {
                match a.as_str() {
                    "--desc" | "--description" => match need_val(a, &mut it) {
                        Ok(d) => desc = Some(d),
                        Err(e) => return usage(e),
                    },
                    "-" => pos.push("-".to_string()),
                    s if s.starts_with('-') => return usage(format!("library save: unknown option '{s}'")),
                    _ => pos.push(a.clone()),
                }
            }
            if pos.len() != 2 {
                return usage("library save requires <title> (<script.js> | -)");
            }
            let (title, src) = (&pos[0], &pos[1]);
            let code = if src == "-" {
                let mut s = String::new();
                if let Err(e) = std::io::stdin().read_to_string(&mut s) {
                    return Out::error(format!("failed reading script from stdin: {e}"), None);
                }
                s
            } else {
                let p = dir_arg(src);
                match std::fs::read_to_string(&p) {
                    Ok(s) => s,
                    Err(e) => return Out::error(format!("cannot read script {}: {e}", p.display()), None),
                }
            };
            let title_key = client.pick_prop("save_script_to_library", &["title", "name"], "title");
            let code_key = client.pick_prop("save_script_to_library", &["script", "code", "content"], "script");
            let desc_key = client.pick_prop("save_script_to_library", &["description", "desc"], "description");
            let mut map = Map::new();
            map.insert(title_key, json!(title));
            map.insert(code_key, json!(code));
            map.insert(desc_key, json!(desc.as_deref().unwrap_or("")));
            match client.call_tool("save_script_to_library", Value::Object(map)) {
                Ok(res) if !res.is_error => {
                    out_with(format!("saved library script '{title}'"))
                        .field("title", J::Str(title.clone()))
                        .field("response", J::Str(res.text))
                }
                Ok(res) => affinity_err(&res.text, false),
                Err(e) => affinity_err(&e, false),
            }
        }
        other => usage(format!("library: unknown action '{other}' (list, read, save)")),
    }
}

// ------------------------------------------------------------------ macro

fn cmd_macro(args: &[String]) -> Out {
    let mut input: Option<PathBuf> = None;
    let mut macro_file: Option<PathBuf> = None;
    let mut out_path: Option<PathBuf> = None;
    let mut af_path: Option<PathBuf> = None;
    let mut format: Option<String> = None;
    let mut preset: Option<String> = None;
    let mut keep_open = false;
    let mut dry = false;
    let mut it = args.iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "--import" => match need_val("--import", &mut it) {
                Ok(p) => macro_file = Some(dir_arg(&p)),
                Err(e) => return usage(e),
            },
            "-o" | "--out" => match need_val(a, &mut it) {
                Ok(p) => out_path = Some(dir_arg(&p)),
                Err(e) => return usage(e),
            },
            "--af" => match need_val("--af", &mut it) {
                Ok(p) => af_path = Some(dir_arg(&p)),
                Err(e) => return usage(e),
            },
            "--format" => match need_val("--format", &mut it) {
                Ok(f) => format = Some(f),
                Err(e) => return usage(e),
            },
            "--preset" => match need_val("--preset", &mut it) {
                Ok(p) => preset = Some(p),
                Err(e) => return usage(e),
            },
            "--keep-open" => keep_open = true,
            "--dry" => dry = true,
            s if s.starts_with('-') => return usage(format!("macro: unknown option '{s}'")),
            _ => {
                if input.is_some() {
                    return usage("macro takes exactly one input file");
                }
                input = Some(dir_arg(a));
            }
        }
    }
    let Some(input) = input else { return usage("macro requires <file>") };
    let Some(macro_file) = macro_file else { return usage("macro requires --import <macro.afmacro>") };
    let Some(out_path) = out_path else { return usage("macro requires -o <out>") };
    let (preset_name, ext) = match resolve_preset(format.as_deref(), preset.as_deref(), Some(&out_path), "png") {
        Ok(r) => r,
        Err(e) => return usage(e),
    };

    let make_script = |in_p: &Path, mac_p: &Path, out_p: &Path, af_p: Option<&Path>| -> String {
        let body = format!(
            "const {{ DocumentCommand }} = require('/commands.js');\n\
             doc = Document.load({});\n\
             doc.importMacro({});\n\
             doc.executeCommand(DocumentCommand.createReplayMacro());\n\
             {}\n{}",
            js_path(in_p),
            js_path(mac_p),
            js_export_and_save(out_p, &preset_name, af_p, None),
            js_sentinel_log("{ macro_applied: true }")
        );
        js_wrap_doc(&body, keep_open)
    };

    if dry {
        let af_dry = af_path.as_ref().map(|_| Path::new("<STAGE_DIR>/out.af"));
        let script = make_script(
            Path::new("<STAGE_DIR>/input"),
            Path::new("<STAGE_DIR>/macro.afmacro"),
            Path::new(&format!("<STAGE_DIR>/out.{ext}")),
            af_dry,
        );
        let mut outs = vec![full(&out_path).display().to_string()];
        if let Some(af) = &af_path {
            outs.push(full(af).display().to_string());
        }
        return dry_out("macro", false, script, outs, format!("dry run: replay macro {} on {}", macro_file.display(), input.display()));
    }

    let mut stage = match StageDir::new() {
        Ok(s) => s,
        Err(e) => return Out::error(e, None),
    };
    let staged_in = match stage.stage_in(&input, None) {
        Ok(p) => p,
        Err(e) => return Out::error(e, None),
    };
    let staged_mac = match stage.stage_in(&macro_file, None) {
        Ok(p) => p,
        Err(e) => return Out::error(e, None),
    };
    let staged_out = match stage.stage_path(&format!("macro_out.{ext}")) {
        Ok(p) => p,
        Err(e) => return Out::error(e, None),
    };
    let staged_af = match &af_path {
        Some(_) => match stage.stage_path("macro_out.af") {
            Ok(p) => Some(p),
            Err(e) => return Out::error(e, None),
        },
        None => None,
    };
    let script = make_script(&staged_in, &staged_mac, &staged_out, staged_af.as_deref());
    let mut client = match connect_default() {
        Ok(c) => c,
        Err((m, f)) => return Out::error(m, f),
    };
    if let Err(e) = client.execute_script(&script) {
        return affinity_err(&e, false);
    }
    if keep_open {
        let _ = stage.keep();
    }
    let saved = match StageDir::copy_out(&staged_out, &out_path) {
        Ok(p) => p,
        Err(e) => return copy_err_with_keep(&mut stage, keep_open, e),
    };
    let saved_af = match (staged_af, &af_path) {
        (Some(sp), Some(dest)) => match StageDir::copy_out(&sp, dest) {
            Ok(p) => Some(p),
            Err(e) => return copy_err_with_keep(&mut stage, keep_open, e),
        },
        _ => None,
    };
    let mut out = out_with(format!("replayed macro {} -> {}", macro_file.display(), saved.display()))
        .field("out", J::Str(saved.display().to_string()))
        .field("preset", J::Str(preset_name));
    if let Some(af) = saved_af {
        out = out.field("af", J::Str(af.display().to_string()));
    }
    finish_stage(&mut stage, keep_open, out)
}

// ------------------------------------------------------------------ Canva Premium Gen AI commands

fn cmd_gen_image(args: &[String]) -> Out {
    let mut prompt: Option<String> = None;
    let mut out_path: Option<PathBuf> = None;
    let mut af_path: Option<PathBuf> = None;
    let mut width: u32 = 1920;
    let mut height: u32 = 1080;
    let mut dpi: u32 = 72;
    let mut format: Option<String> = None;
    let mut preset: Option<String> = None;
    let mut keep_open = false;
    let mut dry = false;
    let mut it = args.iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "-o" | "--out" => match need_val(a, &mut it) {
                Ok(p) => out_path = Some(dir_arg(&p)),
                Err(e) => return usage(e),
            },
            "--width" => match need_val("--width", &mut it).and_then(|v| parse_u32_range("--width", &v, 1, 16384)) {
                Ok(n) => width = n,
                Err(e) => return usage(e),
            },
            "--height" => match need_val("--height", &mut it).and_then(|v| parse_u32_range("--height", &v, 1, 16384)) {
                Ok(n) => height = n,
                Err(e) => return usage(e),
            },
            "--dpi" => match need_val("--dpi", &mut it).and_then(|v| parse_u32_range("--dpi", &v, 1, 2400)) {
                Ok(n) => dpi = n,
                Err(e) => return usage(e),
            },
            "--af" => match need_val("--af", &mut it) {
                Ok(p) => af_path = Some(dir_arg(&p)),
                Err(e) => return usage(e),
            },
            "--format" => match need_val("--format", &mut it) {
                Ok(f) => format = Some(f),
                Err(e) => return usage(e),
            },
            "--preset" => match need_val("--preset", &mut it) {
                Ok(p) => preset = Some(p),
                Err(e) => return usage(e),
            },
            "--keep-open" => keep_open = true,
            "--dry" => dry = true,
            s if s.starts_with('-') => return usage(format!("gen-image: unknown option '{s}'")),
            _ => {
                if prompt.is_some() {
                    return usage("gen-image takes a single prompt string");
                }
                prompt = Some(a.clone());
            }
        }
    }
    let Some(prompt) = prompt.filter(|p| !p.trim().is_empty()) else {
        return usage("gen-image requires a non-empty prompt");
    };
    let Some(out_path) = out_path else { return usage("gen-image requires -o <out.png>") };
    let (preset_name, ext) = match resolve_preset(format.as_deref(), preset.as_deref(), Some(&out_path), "png") {
        Ok(r) => r,
        Err(e) => return usage(e),
    };

    let make_script = |out_p: &Path, af_p: Option<&Path>| -> String {
        let body = format!(
            "{}doc.generateImage({});\n{}\n{}",
            js_create_doc(width, height, dpi),
            js_str(&prompt),
            js_export_and_save(out_p, &preset_name, af_p, None),
            js_sentinel_log("{ generated: true }")
        );
        js_wrap_doc(&body, keep_open)
    };

    if dry {
        let af_dry = af_path.as_ref().map(|_| Path::new("<STAGE_DIR>/out.af"));
        let script = make_script(Path::new(&format!("<STAGE_DIR>/out.{ext}")), af_dry);
        let mut outs = vec![full(&out_path).display().to_string()];
        if let Some(af) = &af_path {
            outs.push(full(af).display().to_string());
        }
        return dry_out("gen-image", true, script, outs, format!("dry run: gen-image {width}x{height} -> {}", out_path.display()));
    }

    let mut stage = match StageDir::new() {
        Ok(s) => s,
        Err(e) => return Out::error(e, None),
    };
    let staged_out = match stage.stage_path(&format!("gen_image.{ext}")) {
        Ok(p) => p,
        Err(e) => return Out::error(e, None),
    };
    let staged_af = match &af_path {
        Some(_) => match stage.stage_path("gen_image.af") {
            Ok(p) => Some(p),
            Err(e) => return Out::error(e, None),
        },
        None => None,
    };
    let script = make_script(&staged_out, staged_af.as_deref());
    let mut client = match connect_default() {
        Ok(c) => c,
        Err((m, f)) => return Out::error(m, f),
    };
    if let Err(e) = client.execute_script(&script) {
        return affinity_err(&e, true);
    }
    if keep_open {
        let _ = stage.keep();
    }
    let saved = match StageDir::copy_out(&staged_out, &out_path) {
        Ok(p) => p,
        Err(e) => return copy_err_with_keep(&mut stage, keep_open, e),
    };
    let saved_af = match (staged_af, &af_path) {
        (Some(sp), Some(dest)) => match StageDir::copy_out(&sp, dest) {
            Ok(p) => Some(p),
            Err(e) => return copy_err_with_keep(&mut stage, keep_open, e),
        },
        _ => None,
    };
    let mut out = out_with(format!("generated {width}x{height} image -> {}", saved.display()))
        .field("out", J::Str(saved.display().to_string()))
        .field("width", J::Int(i64::from(width)))
        .field("height", J::Int(i64::from(height)))
        .field("preset", J::Str(preset_name));
    if let Some(af) = saved_af {
        out = out.field("af", J::Str(af.display().to_string()));
    }
    finish_stage(&mut stage, keep_open, out)
}

fn cmd_gen_vector(args: &[String]) -> Out {
    let mut prompt: Option<String> = None;
    let mut out_path: Option<PathBuf> = None;
    let mut png_path: Option<PathBuf> = None;
    let mut af_path: Option<PathBuf> = None;
    let mut width: u32 = 1024;
    let mut height: u32 = 1024;
    let mut dpi: u32 = 72;
    let mut edge: f64 = 0.5;
    let mut tolerance: f64 = 0.5;
    let mut remove_bg = false;
    let mut preset: Option<String> = None;
    let mut keep_open = false;
    let mut dry = false;
    let mut it = args.iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "-o" | "--out" => match need_val(a, &mut it) {
                Ok(p) => out_path = Some(dir_arg(&p)),
                Err(e) => return usage(e),
            },
            "--png" => match need_val("--png", &mut it) {
                Ok(p) => png_path = Some(dir_arg(&p)),
                Err(e) => return usage(e),
            },
            "--af" => match need_val("--af", &mut it) {
                Ok(p) => af_path = Some(dir_arg(&p)),
                Err(e) => return usage(e),
            },
            "--width" => match need_val("--width", &mut it).and_then(|v| parse_u32_range("--width", &v, 1, 16384)) {
                Ok(n) => width = n,
                Err(e) => return usage(e),
            },
            "--height" => match need_val("--height", &mut it).and_then(|v| parse_u32_range("--height", &v, 1, 16384)) {
                Ok(n) => height = n,
                Err(e) => return usage(e),
            },
            "--dpi" => match need_val("--dpi", &mut it).and_then(|v| parse_u32_range("--dpi", &v, 1, 2400)) {
                Ok(n) => dpi = n,
                Err(e) => return usage(e),
            },
            "--edge" => match need_val("--edge", &mut it).and_then(|v| parse_f64_range("--edge", &v, 0.0, 1.0)) {
                Ok(v) => edge = v,
                Err(e) => return usage(e),
            },
            "--tolerance" => match need_val("--tolerance", &mut it).and_then(|v| parse_f64_range("--tolerance", &v, 0.0, 1.0)) {
                Ok(v) => tolerance = v,
                Err(e) => return usage(e),
            },
            "--remove-bg" => remove_bg = true,
            "--preset" => match need_val("--preset", &mut it) {
                Ok(p) => preset = Some(p),
                Err(e) => return usage(e),
            },
            "--keep-open" => keep_open = true,
            "--dry" => dry = true,
            s if s.starts_with('-') => return usage(format!("gen-vector: unknown option '{s}'")),
            _ => {
                if prompt.is_some() {
                    return usage("gen-vector takes a single prompt string");
                }
                prompt = Some(a.clone());
            }
        }
    }
    let Some(prompt) = prompt.filter(|p| !p.trim().is_empty()) else {
        return usage("gen-vector requires a non-empty prompt");
    };
    let Some(out_path) = out_path else { return usage("gen-vector requires -o <out.svg>") };
    let (preset_name, ext) = match resolve_preset(None, preset.as_deref(), Some(&out_path), "svg") {
        Ok(r) => r,
        Err(e) => return usage(e),
    };

    let make_script = |out_p: &Path, af_p: Option<&Path>, png_p: Option<&Path>| -> String {
        let rm_bg_js = if remove_bg { "  doc.selectAll();\n  doc.removeBackground();\n" } else { "" };
        let body = format!(
            "{}let mode = 'native';\n\
             if (typeof doc.generateVector === 'function') {{\n\
               doc.generateVector({});\n\
             }} else {{\n\
               mode = 'generate_and_trace';\n\
               doc.generateImage(\"Flat clean vector illustration on plain solid white background, crisp shapes, minimal palette, no gradients, no photorealistic texture: \" + {});\n\
             {rm_bg_js}\
               doc.selectAll();\n\
               doc.imageTrace({edge}, {tolerance}, null);\n\
             }}\n\
             {}\n{}",
            js_create_doc(width, height, dpi),
            js_str(&prompt),
            js_str(&prompt),
            js_export_and_save(out_p, &preset_name, af_p, png_p),
            js_sentinel_log("{ mode }")
        );
        js_wrap_doc(&body, keep_open)
    };

    if dry {
        let af_dry = af_path.as_ref().map(|_| Path::new("<STAGE_DIR>/out.af"));
        let png_dry = png_path.as_ref().map(|_| Path::new("<STAGE_DIR>/preview.png"));
        let script = make_script(Path::new(&format!("<STAGE_DIR>/out.{ext}")), af_dry, png_dry);
        let mut outs = vec![full(&out_path).display().to_string()];
        if let Some(p) = &png_path {
            outs.push(full(p).display().to_string());
        }
        if let Some(af) = &af_path {
            outs.push(full(af).display().to_string());
        }
        return dry_out("gen-vector", true, script, outs, format!("dry run: gen-vector {width}x{height} -> {}", out_path.display()));
    }

    let mut stage = match StageDir::new() {
        Ok(s) => s,
        Err(e) => return Out::error(e, None),
    };
    let staged_out = match stage.stage_path(&format!("gen_vector.{ext}")) {
        Ok(p) => p,
        Err(e) => return Out::error(e, None),
    };
    let staged_af = match &af_path {
        Some(_) => match stage.stage_path("gen_vector.af") {
            Ok(p) => Some(p),
            Err(e) => return Out::error(e, None),
        },
        None => None,
    };
    let staged_png = match &png_path {
        Some(_) => match stage.stage_path("gen_vector_preview.png") {
            Ok(p) => Some(p),
            Err(e) => return Out::error(e, None),
        },
        None => None,
    };
    let script = make_script(&staged_out, staged_af.as_deref(), staged_png.as_deref());
    let mut client = match connect_default() {
        Ok(c) => c,
        Err((m, f)) => return Out::error(m, f),
    };
    let (_, parsed) = match client.execute_script(&script) {
        Ok(r) => r,
        Err(e) => return affinity_err(&e, true),
    };
    if keep_open {
        let _ = stage.keep();
    }
    let saved = match StageDir::copy_out(&staged_out, &out_path) {
        Ok(p) => p,
        Err(e) => return copy_err_with_keep(&mut stage, keep_open, e),
    };
    let saved_png = match (staged_png, &png_path) {
        (Some(sp), Some(dest)) => match StageDir::copy_out(&sp, dest) {
            Ok(p) => Some(p),
            Err(e) => return copy_err_with_keep(&mut stage, keep_open, e),
        },
        _ => None,
    };
    let saved_af = match (staged_af, &af_path) {
        (Some(sp), Some(dest)) => match StageDir::copy_out(&sp, dest) {
            Ok(p) => Some(p),
            Err(e) => return copy_err_with_keep(&mut stage, keep_open, e),
        },
        _ => None,
    };
    let mode = parsed.as_ref().and_then(|v| v.get("mode")).and_then(Value::as_str).unwrap_or("generate_and_trace").to_string();
    let mut out = out_with(format!("generated vector ({mode}) -> {}", saved.display()))
        .field("out", J::Str(saved.display().to_string()))
        .field("mode", J::Str(mode))
        .field("preset", J::Str(preset_name));
    if let Some(p) = saved_png {
        out = out.field("png", J::Str(p.display().to_string()));
    }
    if let Some(af) = saved_af {
        out = out.field("af", J::Str(af.display().to_string()));
    }
    finish_stage(&mut stage, keep_open, out)
}

fn cmd_gen_3d(args: &[String]) -> Out {
    let mut input: Option<PathBuf> = None;
    let mut prompt: Option<String> = None;
    let mut out_af: Option<PathBuf> = None;
    let mut png_path: Option<PathBuf> = None;
    let mut width: u32 = 1024;
    let mut height: u32 = 1024;
    let mut dpi: u32 = 72;
    let mut timeout_secs: Option<u32> = None;
    let mut keep_open = false;
    let mut dry = false;
    let mut it = args.iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "--prompt" => match need_val("--prompt", &mut it) {
                Ok(p) => prompt = Some(p),
                Err(e) => return usage(e),
            },
            "-o" | "--out" => match need_val(a, &mut it) {
                Ok(p) => out_af = Some(dir_arg(&p)),
                Err(e) => return usage(e),
            },
            "--png" => match need_val("--png", &mut it) {
                Ok(p) => png_path = Some(dir_arg(&p)),
                Err(e) => return usage(e),
            },
            "--width" => match need_val("--width", &mut it).and_then(|v| parse_u32_range("--width", &v, 1, 16384)) {
                Ok(n) => width = n,
                Err(e) => return usage(e),
            },
            "--height" => match need_val("--height", &mut it).and_then(|v| parse_u32_range("--height", &v, 1, 16384)) {
                Ok(n) => height = n,
                Err(e) => return usage(e),
            },
            "--dpi" => match need_val("--dpi", &mut it).and_then(|v| parse_u32_range("--dpi", &v, 1, 2400)) {
                Ok(n) => dpi = n,
                Err(e) => return usage(e),
            },
            "--timeout" => match need_val("--timeout", &mut it).and_then(|v| parse_u32_range("--timeout", &v, 1, 3600)) {
                Ok(n) => timeout_secs = Some(n),
                Err(e) => return usage(e),
            },
            "--keep-open" => keep_open = true,
            "--dry" => dry = true,
            s if s.starts_with('-') => return usage(format!("gen-3d: unknown option '{s}'")),
            _ => {
                if input.is_some() {
                    return usage("gen-3d takes at most one input file");
                }
                input = Some(dir_arg(a));
            }
        }
    }
    if input.is_some() == prompt.is_some() {
        return usage("gen-3d requires either <input> OR --prompt \"<prompt>\"");
    }
    if let Some(p) = &prompt
        && p.trim().is_empty()
    {
        return usage("gen-3d --prompt cannot be empty");
    }
    let Some(out_af) = out_af else { return usage("gen-3d requires -o <out.af>") };

    let make_script = |staged_in: Option<&Path>, af_p: &Path, png_p: Option<&Path>| -> String {
        let mut body = match (staged_in, &prompt) {
            (Some(p), _) => format!("doc = Document.load({});\n", js_path(p)),
            (None, Some(pr)) => format!("{}doc.generateImage({});\n", js_create_doc(width, height, dpi), js_str(pr)),
            _ => unreachable!(),
        };
        body.push_str("doc.selectAll();\ndoc.layerTo3DModel();\n");
        body.push_str(&format!("doc.saveAs({});\n", js_path(af_p)));
        if let Some(png) = png_p {
            body.push_str(&format!(
                "doc.export({}, FileExportOptions.createWithPresetName(\"PNG\"), FileExportArea.createForWholeDocument(), null);\n",
                js_path(png)
            ));
        }
        body.push_str(&js_sentinel_log("{ generated_3d: true }"));
        js_wrap_doc(&body, keep_open)
    };

    if dry {
        let in_dry = input.as_ref().map(|_| Path::new("<STAGE_DIR>/input"));
        let png_dry = png_path.as_ref().map(|_| Path::new("<STAGE_DIR>/preview.png"));
        let script = make_script(in_dry, Path::new("<STAGE_DIR>/out.af"), png_dry);
        let mut outs = vec![full(&out_af).display().to_string()];
        if let Some(p) = &png_path {
            outs.push(full(p).display().to_string());
        }
        return dry_out("gen-3d", true, script, outs, format!("dry run: gen-3d -> {}", out_af.display()));
    }

    let mut stage = match StageDir::new() {
        Ok(s) => s,
        Err(e) => return Out::error(e, None),
    };
    let staged_in = match &input {
        Some(p) => match stage.stage_in(p, None) {
            Ok(sp) => Some(sp),
            Err(e) => return Out::error(e, None),
        },
        None => None,
    };
    let staged_af = match stage.stage_path("model_3d.af") {
        Ok(p) => p,
        Err(e) => return Out::error(e, None),
    };
    let staged_png = match &png_path {
        Some(_) => match stage.stage_path("model_3d_preview.png") {
            Ok(p) => Some(p),
            Err(e) => return Out::error(e, None),
        },
        None => None,
    };
    let script = make_script(staged_in.as_deref(), &staged_af, staged_png.as_deref());
    let io_timeout = timeout_secs.map_or_else(|| default_io_timeout_or(300), |s| Duration::from_secs(u64::from(s)));
    let mut client = match connect_with_timeout(io_timeout) {
        Ok(c) => c,
        Err((m, f)) => return Out::error(m, f),
    };
    if let Err(e) = client.execute_script(&script) {
        return affinity_err(&e, true);
    }
    if keep_open {
        let _ = stage.keep();
    }
    let saved_af = match StageDir::copy_out(&staged_af, &out_af) {
        Ok(p) => p,
        Err(e) => return copy_err_with_keep(&mut stage, keep_open, e),
    };
    let saved_png = match (staged_png, &png_path) {
        (Some(sp), Some(dest)) => match StageDir::copy_out(&sp, dest) {
            Ok(p) => Some(p),
            Err(e) => return copy_err_with_keep(&mut stage, keep_open, e),
        },
        _ => None,
    };
    let mut out = out_with(format!("generated 3D model -> {}", saved_af.display()))
        .field("out", J::Str(saved_af.display().to_string()));
    if let Some(p) = saved_png {
        out = out.field("png", J::Str(p.display().to_string()));
    }
    finish_stage(&mut stage, keep_open, out)
}

fn cmd_edit(args: &[String]) -> Out {
    let mut pos = Vec::new();
    let mut out_path: Option<PathBuf> = None;
    let mut af_path: Option<PathBuf> = None;
    let mut format: Option<String> = None;
    let mut preset: Option<String> = None;
    let mut keep_open = false;
    let mut dry = false;
    let mut it = args.iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "-o" | "--out" => match need_val(a, &mut it) {
                Ok(p) => out_path = Some(dir_arg(&p)),
                Err(e) => return usage(e),
            },
            "--af" => match need_val("--af", &mut it) {
                Ok(p) => af_path = Some(dir_arg(&p)),
                Err(e) => return usage(e),
            },
            "--format" => match need_val("--format", &mut it) {
                Ok(f) => format = Some(f),
                Err(e) => return usage(e),
            },
            "--preset" => match need_val("--preset", &mut it) {
                Ok(p) => preset = Some(p),
                Err(e) => return usage(e),
            },
            "--keep-open" => keep_open = true,
            "--dry" => dry = true,
            s if s.starts_with('-') => return usage(format!("edit: unknown option '{s}'")),
            _ => pos.push(a.clone()),
        }
    }
    if pos.len() != 2 {
        return usage("edit requires <input> \"<prompt>\" -o <out.png>");
    }
    let input = dir_arg(&pos[0]);
    let prompt = &pos[1];
    if prompt.trim().is_empty() {
        return usage("edit prompt cannot be empty");
    }
    let Some(out_path) = out_path else { return usage("edit requires -o <out.png>") };
    let (preset_name, ext) = match resolve_preset(format.as_deref(), preset.as_deref(), Some(&out_path), "png") {
        Ok(r) => r,
        Err(e) => return usage(e),
    };
    let op = format!("doc.generativeEditImage({});", js_str(prompt));
    run_doc_transform("edit", true, &input, &out_path, af_path.as_deref(), &preset_name, &ext, &op, keep_open, dry)
}

fn cmd_upscale(args: &[String]) -> Out {
    let mut input: Option<PathBuf> = None;
    let mut out_path: Option<PathBuf> = None;
    let mut af_path: Option<PathBuf> = None;
    let mut scale: f64 = 2.0;
    let mut format: Option<String> = None;
    let mut preset: Option<String> = None;
    let mut keep_open = false;
    let mut dry = false;
    let mut it = args.iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "-o" | "--out" => match need_val(a, &mut it) {
                Ok(p) => out_path = Some(dir_arg(&p)),
                Err(e) => return usage(e),
            },
            "--scale" => match need_val("--scale", &mut it).and_then(|v| parse_f64_range("--scale", &v, 1.0, 4.0)) {
                Ok(v) => scale = v,
                Err(e) => return usage(e),
            },
            "--af" => match need_val("--af", &mut it) {
                Ok(p) => af_path = Some(dir_arg(&p)),
                Err(e) => return usage(e),
            },
            "--format" => match need_val("--format", &mut it) {
                Ok(f) => format = Some(f),
                Err(e) => return usage(e),
            },
            "--preset" => match need_val("--preset", &mut it) {
                Ok(p) => preset = Some(p),
                Err(e) => return usage(e),
            },
            "--keep-open" => keep_open = true,
            "--dry" => dry = true,
            s if s.starts_with('-') => return usage(format!("upscale: unknown option '{s}'")),
            _ => {
                if input.is_some() {
                    return usage("upscale takes exactly one input file");
                }
                input = Some(dir_arg(a));
            }
        }
    }
    let Some(input) = input else { return usage("upscale requires <input>") };
    let Some(out_path) = out_path else { return usage("upscale requires -o <out.png>") };
    let (preset_name, ext) = match resolve_preset(format.as_deref(), preset.as_deref(), Some(&out_path), "png") {
        Ok(r) => r,
        Err(e) => return usage(e),
    };
    let op = format!("doc.generativeUpscale({scale}, null);");
    run_doc_transform("upscale", true, &input, &out_path, af_path.as_deref(), &preset_name, &ext, &op, keep_open, dry)
}

fn cmd_simple_doc_ai(action: &str, op_js: &str, premium: bool, args: &[String]) -> Out {
    let mut input: Option<PathBuf> = None;
    let mut out_path: Option<PathBuf> = None;
    let mut af_path: Option<PathBuf> = None;
    let mut format: Option<String> = None;
    let mut preset: Option<String> = None;
    let mut keep_open = false;
    let mut dry = false;
    let mut it = args.iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "-o" | "--out" => match need_val(a, &mut it) {
                Ok(p) => out_path = Some(dir_arg(&p)),
                Err(e) => return usage(e),
            },
            "--af" => match need_val("--af", &mut it) {
                Ok(p) => af_path = Some(dir_arg(&p)),
                Err(e) => return usage(e),
            },
            "--format" => match need_val("--format", &mut it) {
                Ok(f) => format = Some(f),
                Err(e) => return usage(e),
            },
            "--preset" => match need_val("--preset", &mut it) {
                Ok(p) => preset = Some(p),
                Err(e) => return usage(e),
            },
            "--keep-open" => keep_open = true,
            "--dry" => dry = true,
            s if s.starts_with('-') => return usage(format!("{action}: unknown option '{s}'")),
            _ => {
                if input.is_some() {
                    return usage(format!("{action} takes exactly one input file"));
                }
                input = Some(dir_arg(a));
            }
        }
    }
    let Some(input) = input else { return usage(format!("{action} requires <input>")) };
    let Some(out_path) = out_path else { return usage(format!("{action} requires -o <out.png>")) };
    let (preset_name, ext) = match resolve_preset(format.as_deref(), preset.as_deref(), Some(&out_path), "png") {
        Ok(r) => r,
        Err(e) => return usage(e),
    };
    run_doc_transform(action, premium, &input, &out_path, af_path.as_deref(), &preset_name, &ext, op_js, keep_open, dry)
}

fn cmd_decompose(args: &[String]) -> Out {
    let mut input: Option<PathBuf> = None;
    let mut out_dir: Option<PathBuf> = None;
    let mut af_path: Option<PathBuf> = None;
    let mut format: Option<String> = None;
    let mut preset: Option<String> = None;
    let mut keep_open = false;
    let mut dry = false;
    let mut it = args.iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "-o" | "--out" => match need_val(a, &mut it) {
                Ok(p) => out_dir = Some(dir_arg(&p)),
                Err(e) => return usage(e),
            },
            "--af" => match need_val("--af", &mut it) {
                Ok(p) => af_path = Some(dir_arg(&p)),
                Err(e) => return usage(e),
            },
            "--format" => match need_val("--format", &mut it) {
                Ok(f) => format = Some(f),
                Err(e) => return usage(e),
            },
            "--preset" => match need_val("--preset", &mut it) {
                Ok(p) => preset = Some(p),
                Err(e) => return usage(e),
            },
            "--keep-open" => keep_open = true,
            "--dry" => dry = true,
            s if s.starts_with('-') => return usage(format!("decompose: unknown option '{s}'")),
            _ => {
                if input.is_some() {
                    return usage("decompose takes exactly one input file");
                }
                input = Some(dir_arg(a));
            }
        }
    }
    let Some(input) = input else { return usage("decompose requires <input>") };
    let Some(out_dir) = out_dir else { return usage("decompose requires -o <out_dir>") };
    let (preset_name, ext) = match resolve_preset(format.as_deref(), preset.as_deref(), None, "png") {
        Ok(r) => r,
        Err(e) => return usage(e),
    };
    run_layer_export("decompose", true, &input, &out_dir, &preset_name, &ext, Some("doc.decomposeLayer();"), af_path.as_deref(), keep_open, dry)
}

// ------------------------------------------------------------------ Free / Local ML & Vector commands

fn cmd_trace(args: &[String]) -> Out {
    let mut input: Option<PathBuf> = None;
    let mut out_path: Option<PathBuf> = None;
    let mut af_path: Option<PathBuf> = None;
    let mut edge: f64 = 0.5;
    let mut tolerance: f64 = 0.5;
    let mut format: Option<String> = None;
    let mut preset: Option<String> = None;
    let mut keep_open = false;
    let mut dry = false;
    let mut it = args.iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "-o" | "--out" => match need_val(a, &mut it) {
                Ok(p) => out_path = Some(dir_arg(&p)),
                Err(e) => return usage(e),
            },
            "--edge" => match need_val("--edge", &mut it).and_then(|v| parse_f64_range("--edge", &v, 0.0, 1.0)) {
                Ok(v) => edge = v,
                Err(e) => return usage(e),
            },
            "--tolerance" => match need_val("--tolerance", &mut it).and_then(|v| parse_f64_range("--tolerance", &v, 0.0, 1.0)) {
                Ok(v) => tolerance = v,
                Err(e) => return usage(e),
            },
            "--af" => match need_val("--af", &mut it) {
                Ok(p) => af_path = Some(dir_arg(&p)),
                Err(e) => return usage(e),
            },
            "--format" => match need_val("--format", &mut it) {
                Ok(f) => format = Some(f),
                Err(e) => return usage(e),
            },
            "--preset" => match need_val("--preset", &mut it) {
                Ok(p) => preset = Some(p),
                Err(e) => return usage(e),
            },
            "--keep-open" => keep_open = true,
            "--dry" => dry = true,
            s if s.starts_with('-') => return usage(format!("trace: unknown option '{s}'")),
            _ => {
                if input.is_some() {
                    return usage("trace takes exactly one input file");
                }
                input = Some(dir_arg(a));
            }
        }
    }
    let Some(input) = input else { return usage("trace requires <input>") };
    let Some(out_path) = out_path else { return usage("trace requires -o <out.svg>") };
    let (preset_name, ext) = match resolve_preset(format.as_deref(), preset.as_deref(), Some(&out_path), "svg") {
        Ok(r) => r,
        Err(e) => return usage(e),
    };
    let op = format!("doc.imageTrace({edge}, {tolerance}, null);");
    run_doc_transform("trace", false, &input, &out_path, af_path.as_deref(), &preset_name, &ext, &op, keep_open, dry)
}

fn cmd_enhance(args: &[String]) -> Out {
    let mut input: Option<PathBuf> = None;
    let mut out_path: Option<PathBuf> = None;
    let mut af_path: Option<PathBuf> = None;
    let mut format: Option<String> = None;
    let mut preset: Option<String> = None;
    let mut ops: Vec<String> = Vec::new();
    let mut keep_open = false;
    let mut dry = false;
    let mut it = args.iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "-o" | "--out" => match need_val(a, &mut it) {
                Ok(p) => out_path = Some(dir_arg(&p)),
                Err(e) => return usage(e),
            },
            "--denoise" => match need_val("--denoise", &mut it) {
                Ok(spec) => {
                    let parts: Vec<&str> = spec.split(',').collect();
                    if parts.len() != 2 {
                        return usage("--denoise requires <luma,chroma> (each in 0.0..=1.0)");
                    }
                    let luma = match parse_f64_range("--denoise luma", parts[0].trim(), 0.0, 1.0) {
                        Ok(v) => v,
                        Err(e) => return usage(e),
                    };
                    let chroma = match parse_f64_range("--denoise chroma", parts[1].trim(), 0.0, 1.0) {
                        Ok(v) => v,
                        Err(e) => return usage(e),
                    };
                    ops.push(format!("doc.rasterMLDenoise(null, {luma}, {chroma});"));
                }
                Err(e) => return usage(e),
            },
            "--sdr-to-hdr" => match need_val("--sdr-to-hdr", &mut it).and_then(|v| parse_f64_range("--sdr-to-hdr", &v, 0.0, 1.0)) {
                Ok(s) => ops.push(format!("doc.rasterSDRToHDR(null, {s});")),
                Err(e) => return usage(e),
            },
            "--mixed-light" => match need_val("--mixed-light", &mut it) {
                Ok(spec) => {
                    let parts: Vec<&str> = spec.split(',').collect();
                    if !(2..=3).contains(&parts.len()) {
                        return usage("--mixed-light requires <strength,temp[,preserve]>");
                    }
                    let strength = match parse_f64_range("--mixed-light strength", parts[0].trim(), 0.0, 1.0) {
                        Ok(v) => v,
                        Err(e) => return usage(e),
                    };
                    let temp = match parse_f64_range("--mixed-light temp", parts[1].trim(), -1.0, 1.0) {
                        Ok(v) => v,
                        Err(e) => return usage(e),
                    };
                    let preserve = if parts.len() == 3 {
                        match parse_bool_token("--mixed-light preserve", parts[2]) {
                            Ok(b) => b,
                            Err(e) => return usage(e),
                        }
                    } else {
                        true
                    };
                    ops.push(format!("doc.mixedLightCorrection(null, {strength}, {preserve}, {temp});"));
                }
                Err(e) => return usage(e),
            },
            "--auto-color" | "--auto-colour" => ops.push("doc.rasterAutoColours(null);".into()),
            "--auto-contrast" => ops.push("doc.rasterAutoContrast(null);".into()),
            "--auto-levels" => ops.push("doc.rasterAutoLevels(null);".into()),
            "--auto-wb" => ops.push("doc.rasterAutoWhiteBalance(null);".into()),
            "--af" => match need_val("--af", &mut it) {
                Ok(p) => af_path = Some(dir_arg(&p)),
                Err(e) => return usage(e),
            },
            "--format" => match need_val("--format", &mut it) {
                Ok(f) => format = Some(f),
                Err(e) => return usage(e),
            },
            "--preset" => match need_val("--preset", &mut it) {
                Ok(p) => preset = Some(p),
                Err(e) => return usage(e),
            },
            "--keep-open" => keep_open = true,
            "--dry" => dry = true,
            s if s.starts_with('-') => return usage(format!("enhance: unknown option '{s}'")),
            _ => {
                if input.is_some() {
                    return usage("enhance takes exactly one input file");
                }
                input = Some(dir_arg(a));
            }
        }
    }
    let Some(input) = input else { return usage("enhance requires <input>") };
    let Some(out_path) = out_path else { return usage("enhance requires -o <out.png>") };
    if ops.is_empty() {
        return usage("enhance requires at least one filter (--denoise, --sdr-to-hdr, --mixed-light, --auto-color, --auto-contrast, --auto-levels, --auto-wb)");
    }
    let (preset_name, ext) = match resolve_preset(format.as_deref(), preset.as_deref(), Some(&out_path), "png") {
        Ok(r) => r,
        Err(e) => return usage(e),
    };
    let op_js = ops.join("\n");
    run_doc_transform("enhance", false, &input, &out_path, af_path.as_deref(), &preset_name, &ext, &op_js, keep_open, dry)
}

fn image_dims(p: &Path) -> Option<(i64, i64)> {
    let info = super::ffprobe(p).ok()?;
    info.get("streams")?
        .as_array()?
        .iter()
        .find_map(|s| Some((s.get("width")?.as_i64()?, s.get("height")?.as_i64()?)))
        .filter(|&(w, h)| w > 0 && h > 0)
}

fn decode_rgba(p: &Path) -> Option<Vec<u8>> {
    let out = std::process::Command::new("ffmpeg")
        .args(["-v", "error", "-i"])
        .arg(p)
        .args(["-frames:v", "1", "-vf", "format=rgba", "-f", "rawvideo", "-"])
        .output()
        .ok()?;
    if !out.status.success() || out.stdout.is_empty() || out.stdout.len() % 4 != 0 {
        return None;
    }
    Some(out.stdout)
}

fn images_unchanged(input: &Path, output: &Path) -> bool {
    let (Ok(ba), Ok(bb)) = (std::fs::read(input), std::fs::read(output)) else {
        return false;
    };
    if ba.is_empty() || bb.is_empty() {
        return false;
    }
    if ba == bb {
        return true;
    }
    let (Some(da), Some(db)) = (image_dims(input), image_dims(output)) else {
        return false;
    };
    if da != db {
        return false;
    }
    let (Some(pa), Some(pb)) = (decode_rgba(input), decode_rgba(output)) else {
        return false;
    };
    let expected = usize::try_from(da.0).ok().and_then(|w| usize::try_from(da.1).ok()?.checked_mul(w)?.checked_mul(4));
    expected.is_some_and(|n| pa.len() == n && pa == pb)
}

#[allow(clippy::too_many_arguments)]
fn run_doc_transform(
    action: &str,
    premium: bool,
    input: &Path,
    out_path: &Path,
    af_path: Option<&Path>,
    preset_name: &str,
    ext: &str,
    op_js: &str,
    keep_open: bool,
    dry: bool,
) -> Out {
    let make_script = |in_p: &Path, out_p: &Path, af_p: Option<&Path>| -> String {
        let sentinel = if action == "edit" {
            format!("{{ action: {}, exported: true }}", js_str(action))
        } else {
            format!("{{ action: {}, ok: true }}", js_str(action))
        };
        let body = format!(
            "doc = Document.load({});\n\
             doc.selectAll();\n\
             {op_js}\n\
             {}\n{}",
            js_path(in_p),
            js_export_and_save(out_p, preset_name, af_p, None),
            js_sentinel_log(&sentinel)
        );
        js_wrap_doc(&body, keep_open)
    };

    if dry {
        let af_dry = af_path.map(|_| Path::new("<STAGE_DIR>/out.af"));
        let script = make_script(Path::new("<STAGE_DIR>/input"), Path::new(&format!("<STAGE_DIR>/out.{ext}")), af_dry);
        let mut outs = vec![full(out_path).display().to_string()];
        if let Some(af) = af_path {
            outs.push(full(af).display().to_string());
        }
        return dry_out(action, premium, script, outs, format!("dry run: {action} {} -> {}", input.display(), out_path.display()));
    }

    let mut stage = match StageDir::new() {
        Ok(s) => s,
        Err(e) => return Out::error(e, None),
    };
    let staged_in = match stage.stage_in(input, None) {
        Ok(p) => p,
        Err(e) => return Out::error(e, None),
    };
    let staged_out = match stage.stage_path(&format!("{}.{ext}", sanitize_filename(action))) {
        Ok(p) => p,
        Err(e) => return Out::error(e, None),
    };
    let staged_af = match af_path {
        Some(_) => match stage.stage_path(&format!("{}.af", sanitize_filename(action))) {
            Ok(p) => Some(p),
            Err(e) => return Out::error(e, None),
        },
        None => None,
    };
    let script = make_script(&staged_in, &staged_out, staged_af.as_deref());
    let mut client = match connect_default() {
        Ok(c) => c,
        Err((m, f)) => return Out::error(m, f),
    };
    if let Err(e) = client.execute_script(&script) {
        return affinity_err(&e, premium);
    }
    if keep_open {
        let _ = stage.keep();
    }
    if action == "edit" && images_unchanged(&staged_in, &staged_out) {
        let err = Out::error(
            "edit returned an unchanged image",
            Some("erase/patch it with ffmpeg or edit by hand".into()),
        );
        return finish_stage(&mut stage, keep_open, err);
    }
    let saved = match StageDir::copy_out(&staged_out, out_path) {
        Ok(p) => p,
        Err(e) => return copy_err_with_keep(&mut stage, keep_open, e),
    };
    let saved_af = match (staged_af, af_path) {
        (Some(sp), Some(dest)) => match StageDir::copy_out(&sp, dest) {
            Ok(p) => Some(p),
            Err(e) => return copy_err_with_keep(&mut stage, keep_open, e),
        },
        _ => None,
    };
    let mut out = out_with(format!("{action}: {} -> {}", input.display(), saved.display()))
        .field("action", J::Str(action.into()))
        .field("out", J::Str(saved.display().to_string()))
        .field("preset", J::Str(preset_name.into()));
    if let Some(af) = saved_af {
        out = out.field("af", J::Str(af.display().to_string()));
    }
    finish_stage(&mut stage, keep_open, out)
}

// ------------------------------------------------------------------ unit tests

#[cfg(test)]
mod tests {
    use super::*;

    fn s(v: &[&str]) -> Vec<String> {
        v.iter().map(|x| (*x).to_string()).collect()
    }

    fn field<'a>(out: &'a Out, key: &str) -> Option<&'a J> {
        out.fields.iter().find(|(k, _)| k == key).map(|(_, v)| v)
    }

    #[test]
    fn url_parser_accepts_loopback_and_rejects_ssrf_or_malformed() {
        let u = parse_mcp_url("http://127.0.0.1:6767/").unwrap();
        assert_eq!(u.host, "127.0.0.1");
        assert_eq!(u.port, 6767);
        assert_eq!(u.base_path, "");

        let u2 = parse_mcp_url("http://localhost:8080/mcp/").unwrap();
        assert_eq!(u2.host, "localhost");
        assert_eq!(u2.port, 8080);
        assert_eq!(u2.base_path, "/mcp");

        // Default port 80 on loopback
        let u3 = parse_mcp_url("http://localhost").unwrap();
        assert_eq!(u3.host, "localhost");
        assert_eq!(u3.port, 80);

        // IPv6 loopback + bracketed Host header
        let u4 = parse_mcp_url("http://[::1]:6767").unwrap();
        assert_eq!(u4.host, "::1");
        assert_eq!(u4.port, 6767);
        assert_eq!(format_host_header(&u4.host, u4.port), "[::1]:6767");
        assert_eq!(parse_mcp_url("http://[::1]/sse").unwrap().port, 80);

        // DEFAULT_MCP_URL must be http://localhost:6767 (dual-stack ::1 / 127.0.0.1)
        assert_eq!(DEFAULT_MCP_URL, "http://localhost:6767");

        for bad in [
            "",
            "https://127.0.0.1:6767",
            "ftp://localhost:6767",
            "http://example.com:6767",
            "http://192.168.1.5:6767",
            "http://169.254.169.254:80",
            "http://0.0.0.0:6767",
            "http://127.0.0.1:0",
            "http://127.0.0.1:99999",
            "http://localhost:",
            "http://::1:6767",
            "http://user@127.0.0.1:6767",
            "http://127.0.0.1:6767/bad path",
            "http://127.0.0.1:6767\r\nEvil: 1",
        ] {
            assert!(parse_mcp_url(bad).is_err(), "expected error for '{bad}'");
        }
    }

    #[test]
    fn resolve_endpoint_validates_injection_and_origin() {
        let base = parse_mcp_url("http://localhost:6767/mcp").unwrap();
        assert_eq!(resolve_endpoint(&base, "/message?sessionId=1").unwrap().2, "/message?sessionId=1");
        assert_eq!(resolve_endpoint(&base, "message?sessionId=1").unwrap().2, "/mcp/message?sessionId=1");
        assert_eq!(
            resolve_endpoint(&base, "http://[::1]:6767/message?id=2").unwrap(),
            ("::1".into(), 6767, "/message?id=2".into())
        );
        for bad in [
            "",
            "/message HTTP/1.1\r\nX-Evil: 1",
            "/message\nInjected",
            "/message with space",
            "//evil.example/message",
            "http://evil.example:6767/message",
            "http://localhost:9999/message",
            "https://localhost:6767/message",
        ] {
            assert!(resolve_endpoint(&base, bad).is_err(), "expected endpoint error for '{bad}'");
        }
    }

    #[test]
    fn format_presets_map_and_override() {
        assert_eq!(resolve_preset(Some("png"), None, None, "png").unwrap(), ("PNG".into(), "png".into()));
        assert_eq!(resolve_preset(Some("jpeg"), None, None, "png").unwrap(), ("JPEG (Best quality)".into(), "jpg".into()));
        assert_eq!(resolve_preset(Some("webp"), None, None, "png").unwrap(), ("WebP (Lossless, default)".into(), "webp".into()));
        assert_eq!(resolve_preset(Some("svg"), None, None, "png").unwrap(), ("SVG (for export)".into(), "svg".into()));
        assert_eq!(resolve_preset(Some("pdf"), None, None, "png").unwrap(), ("PDF (for export)".into(), "pdf".into()));
        assert_eq!(resolve_preset(Some("psd"), None, None, "png").unwrap(), ("PSD (preserve editability)".into(), "psd".into()));
        assert_eq!(resolve_preset(Some("tiff"), None, None, "png").unwrap(), ("TIFF RGB 8-bit".into(), "tiff".into()));
        assert_eq!(resolve_preset(Some("canva"), None, None, "png").unwrap(), ("Canva Design".into(), "canva".into()));
        assert_eq!(resolve_preset(Some("exr"), None, None, "png").unwrap(), ("OpenEXR 32-bit linear (layered)".into(), "exr".into()));
        assert_eq!(resolve_preset(Some("jxl"), None, None, "png").unwrap(), ("JPEG XL (Best Quality)".into(), "jxl".into()));
        // Extension inference
        assert_eq!(resolve_preset(None, None, Some(Path::new("/tmp/a.webp")), "png").unwrap().0, "WebP (Lossless, default)");
        // Explicit preset override
        assert_eq!(resolve_preset(None, Some("Custom Print"), Some(Path::new("/tmp/a.pdf")), "png").unwrap(), ("Custom Print".into(), "pdf".into()));
        // Invalid format rejected
        assert!(resolve_preset(Some("bmp"), None, None, "png").is_err());
    }

    #[test]
    fn base64_decoder_handles_padding_whitespace_and_errors() {
        assert_eq!(decode_base64("").unwrap(), b"");
        assert_eq!(decode_base64("Zg==").unwrap(), b"f");
        assert_eq!(decode_base64("Zm8=").unwrap(), b"fo");
        assert_eq!(decode_base64("Zm9v").unwrap(), b"foo");
        assert_eq!(decode_base64("SGVsbG8s\r\n IHdvcmxkIQ==").unwrap(), b"Hello, world!");
        assert_eq!(decode_base64("data:image/jpeg;base64,/9j/4AAQ").unwrap(), vec![0xff, 0xd8, 0xff, 0xe0, 0x00, 0x10]);
        assert!(decode_base64("abc").is_err());
        assert!(decode_base64("ab=c").is_err());
        assert!(decode_base64("ab$d").is_err());
    }

    #[test]
    fn chunked_reader_decodes_and_rejects_premature_eof() {
        let wire = b"5;ext=1\r\nevent\r\n9\r\n: message\r\n2\r\n\n\n\r\n0\r\n\r\n";
        let mut r = ChunkedReader::new(&wire[..]);
        let mut out = String::new();
        r.read_to_string(&mut out).unwrap();
        assert_eq!(out, "event: message\n\n");

        // Premature EOF inside chunk data
        let truncated = b"10\r\nabc";
        let mut r2 = ChunkedReader::new(&truncated[..]);
        let mut s2 = String::new();
        let err = r2.read_to_string(&mut s2).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::UnexpectedEof);

        // Premature EOF missing terminating 0 chunk
        let no_zero = b"3\r\nabc\r\n";
        let mut r3 = ChunkedReader::new(&no_zero[..]);
        let mut s3 = String::new();
        let err3 = r3.read_to_string(&mut s3).unwrap_err();
        assert_eq!(err3.kind(), std::io::ErrorKind::UnexpectedEof);
    }

    #[test]
    fn parse_doc_topics_handles_commas_and_newlines() {
        let comma_line = "application.js, artboardinterface.js, document.js, nodes.js";
        assert_eq!(
            parse_doc_topics(comma_line),
            vec!["application.js", "artboardinterface.js", "document.js", "nodes.js"]
        );
        let mixed = "- preamble\n* document.js, nodes.js\n\n";
        assert_eq!(parse_doc_topics(mixed), vec!["preamble", "document.js", "nodes.js"]);
    }

    #[test]
    fn substitute_template_is_non_recursive() {
        let mut vars = BTreeMap::new();
        vars.insert("A".into(), "{{B}}".into());
        vars.insert("B".into(), "expanded".into());
        assert_eq!(substitute_template("x={{A}} y={{B}} z={{UNKNOWN}}", &vars), "x={{B}} y=expanded z={{UNKNOWN}}");
    }

    #[test]
    fn detect_js_error_catches_sentinel_errors_and_raw_traces() {
        assert!(detect_js_error("__AFFINITY_JS_ERROR__:Error: boom").unwrap().contains("boom"));
        assert!(detect_js_error("ERROR: preamble not read").unwrap().contains("preamble"));
        assert!(detect_js_error("TypeError: x is not a function\n    at <eval>:1:1").unwrap().contains("TypeError"));
        assert!(detect_js_error("SyntaxError: unexpected token").unwrap().contains("SyntaxError"));
        assert!(detect_js_error("normal output\nAFFINITY_JSON:{\"ok\":true}").is_none());
    }

    #[test]
    fn sse_parser_ignores_integer_keepalive_pings() {
        let stream = "\
            : heartbeat\n\n\
            event: endpoint\n\
            data: /message?sessionId=abc\n\n\
            data: 1732761600\n\n\
            event: message\n\
            data: 42\n\n\
            data: \"pong\"\n\n\
            event: message\n\
            data: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"ok\":true}}\n\n";
        let (tx, rx) = mpsc::channel();
        parse_sse_stream(stream.as_bytes(), &tx);
        let events: Vec<SseEvent> = rx.try_iter().collect();
        assert!(matches!(&events[0], SseEvent::Endpoint(ep) if ep == "/message?sessionId=abc"));
        assert!(matches!(&events[1], SseEvent::Json(v) if v["id"] == 1 && v["result"]["ok"] == true));
        assert!(matches!(&events[2], SseEvent::Closed(None)));
        assert_eq!(events.len(), 3);
    }

    #[test]
    fn error_mapping_gives_actionable_fix() {
        let (m, f) = map_affinity_error("PERMISSION_DENIED: file outside Desktop", false);
        assert!(m.contains("permission denied"));
        let f = f.unwrap();
        assert!(f.contains("Model Context Protocol") && f.contains("Allow filesystem") && f.contains("Desktop"));

        let (_, f2) = map_affinity_error("NOT_ALLOWED: Canva AI disabled", true);
        assert!(f2.unwrap().contains("Canva Premium"));
    }

    #[test]
    fn stage_dir_creates_non_hidden_folder_cleans_up_and_supports_keep() {
        let base = std::env::temp_dir().join(format!("affinity-unit-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&base).unwrap();
        let src = base.join("sample.png");
        std::fs::write(&src, b"PNGDATA").unwrap();

        let dir_path;
        {
            let pid = std::process::id();
            let p = base.join(format!("affinity_stage_{pid}_unit"));
            std::fs::create_dir_all(&p).unwrap();
            let mut st = StageDir { path: full(&p), in_counter: 0, keep: false };
            dir_path = st.dir().to_path_buf();
            assert!(!dir_path.file_name().unwrap().to_string_lossy().starts_with('.'));
            let staged = st.stage_in(&src, None).unwrap();
            assert_eq!(std::fs::read(&staged).unwrap(), b"PNGDATA");
            let dest = base.join("nested/out.png");
            let copied = StageDir::copy_out(&staged, &dest).unwrap();
            assert_eq!(std::fs::read(&copied).unwrap(), b"PNGDATA");
            assert!(st.stage_path(".hidden.png").is_err());
            assert!(st.stage_path("../escape.png").is_err());
        }
        assert!(!dir_path.exists(), "StageDir must delete itself on Drop");

        let kept_path;
        {
            let p = base.join("affinity_stage_keep_unit");
            std::fs::create_dir_all(&p).unwrap();
            let mut st = StageDir { path: full(&p), in_counter: 0, keep: false };
            kept_path = st.keep();
        }
        assert!(kept_path.exists(), "StageDir::keep() must preserve folder on Drop");
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn dry_runs_and_help_generate_verified_sdk_calls() {
        let ctx = Ctx { text: false, dir: None };

        // Help / bare invocation returns ok: true
        for argv in [&[][..], &["help"], &["--help"], &["-h"]] {
            let h = run(&ctx, &s(argv));
            assert!(h.errors.is_empty(), "help should be ok for {argv:?}");
            assert!(h.exit.is_none());
            assert!(field(&h, "subcommands").is_some());
        }

        // gen-image dry run: UnitType.Pixel MUST come before opts.width and opts.height!
        let o = run(&ctx, &s(&["gen-image", "neon Tokyo alley", "-o", "/tmp/x.png", "--dry"]));
        assert!(o.errors.is_empty());
        assert!(matches!(field(&o, "dry"), Some(J::Bool(true))));
        assert!(matches!(field(&o, "premium"), Some(J::Bool(true))));
        let Some(J::Str(js)) = field(&o, "script") else { panic!("no script") };
        assert!(js.contains("NewDocumentOptions.createDefault()"));
        let idx_units = js.find("opts.units = UnitType.Pixel;").expect("must set UnitType.Pixel");
        let idx_width = js.find("opts.width = 1920;").expect("must set width");
        let idx_height = js.find("opts.height = 1080;").expect("must set height");
        assert!(idx_units < idx_width && idx_units < idx_height, "units must be set before width/height");
        assert!(js.contains("doc.generateImage(\"neon Tokyo alley\")"));
        assert!(js.contains("doc.close()"));

        // template --replace-img dry run: includes ImageNode BitmapFill swap + RasterNode fallback
        let tpl = run(&ctx, &s(&["template", "/tmp/t.af", "--replace-img", "Hero=/tmp/h.png", "-o", "/tmp/o.png", "--dry"]));
        let Some(J::Str(tpl_js)) = field(&tpl, "script") else { panic!("no script") };
        assert!(tpl_js.contains("Bitmap.loadFromFile(imgPath)"));
        assert!(tpl_js.contains("BitmapFill.create(bm)"));
        assert!(tpl_js.contains("cloneWithNewFill(bf)"));
        assert!(tpl_js.contains("doc.setBrushFillDescriptor(newFd, n)"));
        assert!(tpl_js.contains("createReplaceBitmapCommand"));

        // upscale range validation + arg order (scale is 1st arg!)
        assert_eq!(run(&ctx, &s(&["upscale", "/tmp/a.png", "-o", "/tmp/b.png", "--scale", "5.0", "--dry"])).exit, Some(2));
        assert_eq!(run(&ctx, &s(&["upscale", "/tmp/a.png", "-o", "/tmp/b.png", "--scale", "0.5", "--dry"])).exit, Some(2));
        let u = run(&ctx, &s(&["upscale", "/tmp/a.png", "-o", "/tmp/b.png", "--scale", "3.0", "--dry"]));
        let Some(J::Str(ujs)) = field(&u, "script") else { panic!("no script") };
        assert!(ujs.contains("doc.generativeUpscale(3, null)"));

        // trace range validation + verified imageTrace(edge, tol, null)
        assert_eq!(run(&ctx, &s(&["trace", "/tmp/a.png", "-o", "/tmp/b.svg", "--edge", "1.5", "--dry"])).exit, Some(2));
        let t = run(&ctx, &s(&["trace", "/tmp/a.png", "-o", "/tmp/b.svg", "--edge", "0.3", "--tolerance", "0.7", "--dry"]));
        assert!(matches!(field(&t, "premium"), Some(J::Bool(false))));
        let Some(J::Str(tjs)) = field(&t, "script") else { panic!("no script") };
        assert!(tjs.contains("doc.imageTrace(0.3, 0.7, null)"));

        // gen-vector checks dynamic generateVector + fallback pipeline
        let gv = run(&ctx, &s(&["gen-vector", "cat icon", "-o", "/tmp/cat.svg", "--remove-bg", "--dry"]));
        let Some(J::Str(gvjs)) = field(&gv, "script") else { panic!("no script") };
        assert!(gvjs.contains("typeof doc.generateVector === 'function'"));
        assert!(gvjs.contains("doc.removeBackground()"));
        assert!(gvjs.contains("doc.imageTrace(0.5, 0.5, null)"));

        // gen-3d requires input XOR prompt
        assert_eq!(run(&ctx, &s(&["gen-3d", "-o", "/tmp/m.af", "--dry"])).exit, Some(2));
        assert_eq!(run(&ctx, &s(&["gen-3d", "/tmp/a.png", "--prompt", "x", "-o", "/tmp/m.af", "--dry"])).exit, Some(2));
        let g3 = run(&ctx, &s(&["gen-3d", "--prompt", "ceramic vase", "-o", "/tmp/m.af", "--png", "/tmp/m.png", "--dry"]));
        let Some(J::Str(g3js)) = field(&g3, "script") else { panic!("no script") };
        assert!(g3js.contains("doc.layerTo3DModel()"));
        assert!(g3js.contains("doc.saveAs("));

        // enhance requires >=1 filter + range checks
        assert_eq!(run(&ctx, &s(&["enhance", "/tmp/a.png", "-o", "/tmp/b.png", "--dry"])).exit, Some(2));
        assert_eq!(run(&ctx, &s(&["enhance", "/tmp/a.png", "-o", "/tmp/b.png", "--mixed-light", "0.5,2.0", "--dry"])).exit, Some(2));
        let en = run(&ctx, &s(&["enhance", "/tmp/a.png", "-o", "/tmp/b.png", "--denoise", "0.4,0.6", "--sdr-to-hdr", "0.8", "--mixed-light", "0.5,-0.2,false", "--auto-wb", "--dry"]));
        let Some(J::Str(enjs)) = field(&en, "script") else { panic!("no script") };
        assert!(enjs.contains("doc.rasterMLDenoise(null, 0.4, 0.6)"));
        assert!(enjs.contains("doc.rasterSDRToHDR(null, 0.8)"));
        assert!(enjs.contains("doc.mixedLightCorrection(null, 0.5, false, -0.2)"));
        assert!(enjs.contains("doc.rasterAutoWhiteBalance(null)"));

        // gen-3d --timeout validation and dry run
        assert_eq!(run(&ctx, &s(&["gen-3d", "/tmp/a.png", "-o", "/tmp/m.af", "--timeout", "0", "--dry"])).exit, Some(2));
        let g3t = run(&ctx, &s(&["gen-3d", "/tmp/a.png", "-o", "/tmp/m.af", "--timeout", "360", "--dry"]));
        assert!(g3t.errors.is_empty());

        // macro uses DocumentCommand.createReplayMacro()
        let mac = run(&ctx, &s(&["macro", "/tmp/a.png", "--import", "/tmp/m.afmacro", "-o", "/tmp/b.png", "--dry"]));
        let Some(J::Str(mjs)) = field(&mac, "script") else { panic!("no script") };
        assert!(mjs.contains("doc.importMacro(") && mjs.contains("DocumentCommand.createReplayMacro()"));
    }

    #[test]
    fn chunked_reader_requires_trailer_blank_line() {
        let mut ok_plain = ChunkedReader::new(std::io::Cursor::new(b"2\r\nhi\r\n0\r\n\r\n".as_slice()));
        let mut s = String::new();
        ok_plain.read_to_string(&mut s).unwrap();
        assert_eq!(s, "hi");

        let mut ok_trailer = ChunkedReader::new(std::io::Cursor::new(b"2\r\nhi\r\n0\r\nX-Tr: 1\r\n\r\n".as_slice()));
        let mut s2 = String::new();
        ok_trailer.read_to_string(&mut s2).unwrap();
        assert_eq!(s2, "hi");

        let mut truncated = ChunkedReader::new(std::io::Cursor::new(b"2\r\nhi\r\n0\r\n".as_slice()));
        let mut s3 = String::new();
        let err = truncated.read_to_string(&mut s3).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::UnexpectedEof);
    }

    #[test]
    fn edit_unchanged_detection_and_no_premature_ok() {
        let ctx = Ctx { text: false, dir: None };
        let ed = run(&ctx, &s(&["edit", "/tmp/a.png", "erase face", "-o", "/tmp/b.png", "--dry"]));
        let Some(J::Str(ejs)) = field(&ed, "script") else { panic!("no edit script") };
        assert!(ejs.contains("doc.generativeEditImage(\"erase face\")"));
        assert!(!ejs.contains("ok: true"), "edit script must not log ok: true before checking pixels: {ejs}");

        let d = std::env::temp_dir().join(format!("affinity-diff-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        let f1 = d.join("in.png");
        let f2 = d.join("same.png");
        let f3 = d.join("mock_diff.png");
        std::fs::write(&f1, b"RAW_BYTES").unwrap();
        std::fs::write(&f2, b"RAW_BYTES").unwrap();
        std::fs::write(&f3, b"OTHER_BYTES").unwrap();
        assert!(images_unchanged(&f1, &f2));
        assert!(!images_unchanged(&f1, &f3));
        let _ = std::fs::remove_dir_all(&d);
    }
}
