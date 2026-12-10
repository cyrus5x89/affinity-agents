//! Standalone CLI for Affinity 3.3.3 built-in MCP server (`affinity <subcommand> ...`).
//!
//! Global options: `--text` (plain summary instead of JSON), `--` (end global options).
//! Output: one JSON object `{summary, ..., errors, warnings, ok}` (indent 1, UTF-8), or with
//! `--text` a short OK / NOT OK summary; exit 0 ok, 1 error, 2 bad usage.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use serde_json::Value;

mod affinity;

// ------------------------------------------------------------------ JSON out (indent-1 layout)

enum J {
    Null,
    Bool(bool),
    Int(i64),
    Num(f64),
    Str(String),
    Arr(Vec<J>),
    Obj(Vec<(String, J)>),
}

fn quote(s: &str, o: &mut String) {
    o.push('"');
    for c in s.chars() {
        match c {
            '"' => o.push_str("\\\""),
            '\\' => o.push_str("\\\\"),
            '\n' => o.push_str("\\n"),
            '\r' => o.push_str("\\r"),
            '\t' => o.push_str("\\t"),
            '\u{08}' => o.push_str("\\b"),
            '\u{0c}' => o.push_str("\\f"),
            c if (c as u32) < 0x20 => o.push_str(&format!("\\u{:04x}", c as u32)),
            c => o.push(c),
        }
    }
    o.push('"');
}

fn py_float(x: f64) -> String {
    let a = x.abs();
    if a != 0.0 && !(1e-4..1e16).contains(&a) {
        let s = format!("{x:e}");
        let (mant, exp) = s.split_once('e').unwrap_or((&s, "0"));
        let (sign, digits) = exp.strip_prefix('-').map_or(("+", exp), |d| ("-", d));
        return format!("{mant}e{sign}{digits:0>2}");
    }
    let s = x.to_string();
    if s.contains('.') { s } else { s + ".0" }
}

fn newline(depth: usize, o: &mut String) {
    o.push('\n');
    o.extend(std::iter::repeat_n(' ', depth));
}

fn write_json(j: &J, depth: usize, o: &mut String) {
    match j {
        J::Null => o.push_str("null"),
        J::Bool(b) => o.push_str(if *b { "true" } else { "false" }),
        J::Int(n) => o.push_str(&n.to_string()),
        J::Num(x) if x.is_finite() => o.push_str(&py_float(*x)),
        J::Num(_) => o.push_str("null"),
        J::Str(s) => quote(s, o),
        J::Arr(v) if v.is_empty() => o.push_str("[]"),
        J::Obj(v) if v.is_empty() => o.push_str("{}"),
        J::Arr(v) => {
            o.push('[');
            for (i, x) in v.iter().enumerate() {
                if i > 0 {
                    o.push(',');
                }
                newline(depth + 1, o);
                write_json(x, depth + 1, o);
            }
            newline(depth, o);
            o.push(']');
        }
        J::Obj(v) => {
            o.push('{');
            for (i, (k, x)) in v.iter().enumerate() {
                if i > 0 {
                    o.push(',');
                }
                newline(depth + 1, o);
                quote(k, o);
                o.push_str(": ");
                write_json(x, depth + 1, o);
            }
            newline(depth, o);
            o.push('}');
        }
    }
}

fn from_value(v: &Value) -> J {
    match v {
        Value::Null => J::Null,
        Value::Bool(b) => J::Bool(*b),
        Value::Number(n) => n.as_i64().map_or_else(|| J::Num(n.as_f64().unwrap_or(f64::NAN)), J::Int),
        Value::String(s) => J::Str(s.clone()),
        Value::Array(a) => J::Arr(a.iter().map(from_value).collect()),
        Value::Object(o) => J::Obj(o.iter().map(|(k, x)| (k.clone(), from_value(x))).collect()),
    }
}

struct Msg {
    msg: String,
    fix: Option<String>,
}

#[derive(Default)]
struct Out {
    summary: Option<String>,
    fields: Vec<(String, J)>,
    errors: Vec<Msg>,
    warnings: Vec<Msg>,
    exit: Option<u8>,
}

impl Out {
    fn error(msg: impl Into<String>, fix: Option<String>) -> Out {
        Out { errors: vec![Msg { msg: msg.into(), fix }], ..Out::default() }
    }

    fn field(mut self, key: &str, value: J) -> Out {
        self.fields.push((key.to_string(), value));
        self
    }

    fn emit(self, text: bool) -> ExitCode {
        let ok = self.errors.is_empty();
        let exit = self.exit.unwrap_or(if ok { 0 } else { 1 });
        let mut o = String::new();
        if text {
            o.push_str(if ok { "OK" } else { "NOT OK" });
            if let Some(s) = self.summary.as_deref().filter(|s| !s.is_empty()) {
                o.push_str("  ");
                o.push_str(s);
            }
            o.push('\n');
            for (kind, list) in [("error", &self.errors), ("warning", &self.warnings)] {
                for m in list {
                    o.push_str(&format!("  {kind}: {}", m.msg));
                    if let Some(f) = m.fix.as_deref().filter(|f| !f.is_empty()) {
                        o.push_str(&format!("  -> {f}"));
                    }
                    o.push('\n');
                }
            }
        } else {
            let msgs = |v: &[Msg]| {
                J::Arr(
                    v.iter()
                        .map(|m| {
                            let mut f = vec![("msg".to_string(), J::Str(m.msg.clone()))];
                            if let Some(x) = &m.fix {
                                f.push(("fix".to_string(), J::Str(x.clone())));
                            }
                            J::Obj(f)
                        })
                        .collect(),
                )
            };
            let mut f = Vec::new();
            if let Some(s) = &self.summary {
                f.push(("summary".to_string(), J::Str(s.clone())));
            }
            f.extend(self.fields);
            f.push(("errors".to_string(), msgs(&self.errors)));
            f.push(("warnings".to_string(), msgs(&self.warnings)));
            f.push(("ok".to_string(), J::Bool(ok)));
            write_json(&J::Obj(f), 0, &mut o);
            o.push('\n');
        }
        let _ = std::io::stdout().lock().write_all(o.as_bytes());
        ExitCode::from(exit)
    }
}

// ------------------------------------------------------------------ shared helpers

struct Ctx {
    text: bool,
    #[allow(dead_code)]
    dir: Option<PathBuf>,
}

fn home() -> Option<PathBuf> {
    std::env::var_os(if cfg!(windows) { "USERPROFILE" } else { "HOME" }).map(PathBuf::from)
}

/// Absolute path with symlinks resolved when it exists, without Windows \\?\ prefix.
fn full(p: &Path) -> PathBuf {
    let p = std::fs::canonicalize(p).or_else(|_| std::path::absolute(p)).unwrap_or_else(|_| p.to_path_buf());
    match p.to_str().and_then(|s| s.strip_prefix(r"\\?\")) {
        Some(rest) if !rest.starts_with("UNC\\") => PathBuf::from(rest),
        _ => p,
    }
}

/// Expands a leading `~` to the user's home directory (and strips an optional leading `=`).
fn dir_arg(d: &str) -> PathBuf {
    let d = d.strip_prefix('=').unwrap_or(d);
    match (d.strip_prefix('~'), home()) {
        (Some(rest), Some(h)) if rest.is_empty() || rest.starts_with(['/', '\\']) => h.join(rest.trim_start_matches(['/', '\\'])),
        _ => PathBuf::from(d),
    }
}

fn ffprobe(p: &Path) -> Result<Value, String> {
    let out = std::process::Command::new("ffprobe")
        .args(["-v", "error", "-show_streams", "-show_format", "-of", "json"])
        .arg(p)
        .output()
        .map_err(|e| format!("ffprobe did not start: {e}"))?;
    if !out.status.success() {
        let err = String::from_utf8_lossy(&out.stderr);
        return Err(format!("ffprobe cannot read it: {}", err.trim().lines().last().unwrap_or("no output")));
    }
    serde_json::from_slice(&out.stdout).map_err(|e| format!("ffprobe gave no JSON: {e}"))
}

fn parse(args: Vec<String>) -> (Ctx, Vec<String>) {
    let mut ctx = Ctx { text: false, dir: None };
    let mut rest = Vec::new();
    let mut it = args.into_iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "--" => {
                rest.extend(it);
                break;
            }
            "--text" => ctx.text = true,
            _ => rest.push(a),
        }
    }
    (ctx, rest)
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args_os().skip(1).map(|a| a.to_string_lossy().into_owned()).collect();
    let (ctx, rest) = parse(args);
    affinity::run(&ctx, &rest).emit(ctx.text)
}
