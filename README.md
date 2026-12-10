# affinity-agents

Standalone Pure-Rust CLI (`affinity`) and AI agent skill for driving **Affinity 3.3+** via its built-in Model Context Protocol (MCP) server (`http://localhost:6767`).

Designed for headless design automation, batch thumbnails & paid-social creatives, Canva Premium Generative AI, local ML photo polish, vector tracing, layer inspection, instant visual QA renders, and multi-format exports — with a predictable JSON output contract built for AI agents and scripts.

> **Using an AI coding agent?** See **[AGENTS.md](AGENTS.md)** for agent installation (Claude Code, Antigravity, Codex CLI, OpenCode), the JSON output contract, operating protocol, and strict guardrails.

---

## Architecture Highlights

- **Single Pure-Rust Binary (`affinity`)**: Minimal dependency footprint — Rust standard library + `regex` + `serde_json` only (no async runtime, no HTTP crate, no Node/Python required at runtime).
- **Direct HTTP/1.1 + SSE MCP Client**: Built directly on `std::net::TcpStream` (MCP protocol `2025-11-25`) over dual-stack loopback (`::1` / `127.0.0.1`, default `http://localhost:6767`). Supports both raw streaming and `Transfer-Encoding: chunked` SSE, ignores Affinity 3.3.3 non-object keepalive frames, and automatically reads the SDK `preamble` before running any script.
- **Automatic Desktop Sandbox Staging (RAII)**: Affinity's JS runtime only reads/writes non-hidden paths inside `~/Desktop`. `affinity` automatically stages inputs into `~/Desktop/affinity_stage_<pid>_<nonce>_<seq>/`, atomically copies outputs to your destination path, and deletes the staging folder on exit unless `--keep-open` is passed.
- **Hard-Coded Privacy & SSRF Guards**:
  - Refuses to invoke `search_sdk_hints`, `add_sdk_hint`, or `report_sdk_issue` (tools that upload data to Canva).
  - Rejects any non-loopback `AFFINITY_MCP` host (only `localhost`, `127.0.0.1`, and `[::1]` over `http://` are allowed).
- **Dry-Run Previews (`--dry`)**: Preview the exact generated Affinity JS and planned output paths before touching Affinity or spending Canva AI credits.

---

## Prerequisites & Affinity 3.3+ MCP Setup

1. **OS & App**:
   - **macOS** (primary; `affinity launch` uses `open -g -a /Applications/Affinity.app` and `affinity status` inspects macOS MCP preferences).
   - **Windows** is also supported (`affinity launch` auto-discovers `Affinity.exe` or uses `AFFINITY_LAUNCH_CMD`, with transient file-lock retry on export).
   - **Affinity 3.3+** installed and signed in (Canva Premium / AI Studio subscription required only for the Gen AI commands; local ML, vector trace, templates, inspect, render, export, run, library, and macro use 0 credits).
   - Optional: `ffmpeg` / `ffprobe` on `PATH` enables pixel-level unchanged-image detection on `affinity edit`.
2. **Enable MCP Server in Affinity**:
   - Open **Affinity → Settings → Model Context Protocol** and enable:
     - **Enable MCP Server** (`EnableMCPServer`)
     - **Allow filesystem** (`MCPFileSystem`)
     - **Allow Canva AI Studio features** (`MCPCanvaAI`, required for Gen AI commands)
     - **Allow network** (`MCPNetwork`, if your scripts require it)
3. **Verify Connection**:
   ```bash
   affinity status --text
   ```
   Expected output when Affinity is running with MCP enabled:
   ```text
   OK  Affinity v3.3.3 connected (11 tools, 0 open docs)
   ```

---

## Build, Test & Install

Requires Rust toolchain (`rust-version = "1.99"`, Rust 2024 edition).

```bash
# Build optimized release binary
cargo build --release

# Run unit & integration test suite
cargo test

# Lint with strict warnings
cargo clippy --all-targets -- -D warnings

# Inspect CLI help
./target/release/affinity --help
```

### Optional Installation

The repository stays standalone by default (nothing is symlinked automatically):

```bash
# Put `affinity` on your PATH
mkdir -p ~/.local/bin
ln -sf "$(pwd)/target/release/affinity" ~/.local/bin/affinity

# Link the agent skill (pick the directory used by your agent)
ln -sfn "$(pwd)/skills/affinity" ~/.claude/skills/affinity          # Claude Code
ln -sfn "$(pwd)/skills/affinity" ~/.agents/skills/affinity          # Generic / Antigravity
ln -sfn "$(pwd)/skills/affinity" ~/.gemini/config/skills/affinity   # Antigravity config
ln -sfn "$(pwd)/skills/affinity" ~/.codex/skills/affinity           # Codex CLI
```

---

## Global Flags & Output Contract

Global flags must precede the subcommand (or stop parsing with `--`):

| Flag | Description |
| :--- | :--- |
| `--text` | Emit a concise human-readable `OK` / `NOT OK` summary + warnings/errors instead of JSON. |
| `--` | End global option parsing. |

- **Default output (JSON)**: A single UTF-8 JSON object (`indent=1`):
  ```json
  {
   "summary": "...",
   "errors": [],
   "warnings": [],
   "ok": true
  }
  ```
  Each error/warning item has `{"msg": "...", "fix": "..."}` (`fix` included when an actionable remediation exists).
- **Exit codes**: `0` = success (`ok: true`), `1` = runtime or MCP error, `2` = invalid CLI arguments or range validation failure.

---

## Feature Catalog

Every subcommand and flag below is verified directly against `src/affinity.rs`.

### 1. Connection & Discovery

| Command | Usage & Flags | Description |
| :--- | :--- | :--- |
| `help` | `affinity [help \| --help \| -h]` | Outputs usage, subcommand list, default MCP URL, and supported environment variables. |
| `status` (`ping`) | `affinity status` | Checks MCP reachability (`http://localhost:6767`), Affinity version, open documents, available MCP tools, and (on macOS) `com.canva.affinity` MCP permission flags (`EnableMCPServer`, `MCPCanvaAI`, `MCPFileSystem`, `MCPNetwork`). |
| `launch` | `affinity launch [--wait 30]` | Starts Affinity quietly in the background and polls until MCP SSE responds (`--wait` `0..=300`s, default `30`). No-op if already connected. |
| `docs` | `affinity docs [--list \| --search <q> \| <topic>]` | Queries Affinity's bundled local JS SDK docs (`commands.js`, `document.js`, `exportconfig.js`, `ts/commands.d.ts`, etc.) without external uploads. |

### 2. Canva Premium Gen AI (Credit-Spending — Always Test with `--dry` First)

**Common flags** supported across Gen AI commands (unless noted):
- `-o` / `--out <path>` — output file or directory (required)
- `--format <fmt>` — format shorthand (`png`, `jpg`/`jpeg`, `webp`, `svg`, `pdf`, `psd`, `tiff`/`tif`, `canva`, `exr`, `jxl`); inferred from `-o` extension if omitted (default `png`)
- `--preset "<exact>"` — override with any exact Affinity export preset name
- `--af <out.af>` — also save the editable Affinity document (`.af`)
- `--keep-open` — leave the document open in Affinity and preserve the staging folder (reported in `stage_kept`)
- `--dry` — print generated Affinity JS and planned outputs without connecting or spending credits
- `--dpi <N>` (`1..=2400`, default `72`) — applies only to document-creating commands (`gen-image`, `gen-vector`, `gen-3d`)

| Command | Usage & Specific Flags | Underlying SDK Call & Notes |
| :--- | :--- | :--- |
| `gen-image` | `affinity gen-image "<prompt>" -o <out.png> [--width 1920 --height 1080 --dpi 72]` + common | `doc.generateImage(prompt)`. Width/height `1..=16384` (defaults `1920x1080`). Uses Affinity's configured AI Quality (e.g. GPT Image 2 Premium). |
| `gen-vector` | `affinity gen-vector "<prompt>" -o <out.svg> [--width 1024 --height 1024 --dpi 72 --edge 0.5 --tolerance 0.5 --remove-bg --png <preview.png> --preset "<exact>" --af <out.af> --keep-open --dry]` | No `--format` flag (defaults to SVG). Auto-detects native `doc.generateVector` on 3.4+; on 3.3.3 automatically falls back to `generateImage` → optional `removeBackground` (`--remove-bg`) → `imageTrace` → SVG. Reports `mode` (`"native"` or `"generate_and_trace"`). |
| `gen-3d` | `affinity gen-3d (<input> \| --prompt "<p>") -o <out.af> [--png <preview.png> --width 1024 --height 1024 --dpi 72 --timeout 300 --keep-open --dry]` | No `--format`/`--preset`. Runs `doc.layerTo3DModel()` (optionally preceded by `doc.generateImage` when `--prompt` is given) and saves a rotatable 3D model `.af` + optional PNG preview. Default timeout `300s` (`--timeout` `1..=3600`). |
| `edit` | `affinity edit <input> "<prompt>" -o <out.png>` + common | `doc.generativeEditImage(prompt)`. Verifies the output actually changed (bytes + RGBA pixel check via `ffprobe`/`ffmpeg` when available) and returns an error if Affinity emitted an unchanged image. |
| `upscale` | `affinity upscale <input> -o <out.png> [--scale 2.0]` + common | `doc.generativeUpscale(scale, null)`. `--scale` range `1.0..=4.0` (default `2.0`). |
| `remove-bg` | `affinity remove-bg <input> -o <out.png>` + common | `doc.removeBackground()`. |
| `select-subject` | `affinity select-subject <input> -o <out.png>` + common | `doc.selectSubject()`. |
| `decompose` | `affinity decompose <input> -o <out_dir>` + common | `doc.decomposeLayer()`. Exports each resulting top-level layer as `layer_01_<slug>.<ext>`, etc., plus `manifest.json` in `<out_dir>`. |
| `depth` | `affinity depth <input> -o <out.png>` + common | `doc.detectDepth()`. Generates a depth map for 2.5D parallax or depth-of-field compositing. |
| `colourise` (`colorise`, `colorize`) | `affinity colourise <input> -o <out.png>` + common | `doc.colourise()`. |

> **Affinity 3.3.3.5004 `gen-3d` Note**: On Affinity 3.3.3.5004, `doc.layerTo3DModel()` invoked over MCP can time out at 180s and stall the 3D job inside Affinity. If headless `gen-3d` hangs, use Affinity's interactive **Generate Image → 3D Model** panel directly.

### 3. Free / 0-Credit Local ML & Vector

These commands run locally inside Affinity and spend **0 Canva AI credits**.

| Command | Usage & Flags | Underlying SDK Calls & Ranges |
| :--- | :--- | :--- |
| `trace` | `affinity trace <input> -o <out.svg> [--edge 0.5 --tolerance 0.5 --format fmt --preset "<exact>" --af <out.af> --keep-open --dry]` | `doc.imageTrace(edge, tolerance, null)`. `--edge` and `--tolerance` in `0.0..=1.0` (defaults `0.5`). Default format `svg`. |
| `enhance` | `affinity enhance <input> -o <out.png> [filters...] [--format fmt --preset "<exact>" --af <out.af> --keep-open --dry]` | Requires at least one filter (applied in CLI argument order):<br>• `--denoise <luma,chroma>` (`0.0..=1.0` each) → `rasterMLDenoise`<br>• `--sdr-to-hdr <0..1>` → `rasterSDRToHDR`<br>• `--mixed-light <strength,temp[,preserve]>` (`strength` `0.0..=1.0`, `temp` `-1.0..=1.0`, optional bool `preserve` default `true`) → `mixedLightCorrection`<br>• `--auto-color` / `--auto-colour` → `rasterAutoColours`<br>• `--auto-contrast` → `rasterAutoContrast`<br>• `--auto-levels` → `rasterAutoLevels`<br>• `--auto-wb` → `rasterAutoWhiteBalance` |

### 4. High-Productivity Automation & Batch

| Command | Usage & Flags | Description |
| :--- | :--- | :--- |
| `run` | `affinity run (<script.js> \| -) [--var KEY=VAL ...] [--stage [alias=]<file> ...] [--out <stage_name>:<dest> ...] [--dry]` | Runs any Affinity JS script (file or stdin `-`) with automatic staging & cleanup. Non-recursively replaces `{{KEY}}` variables plus built-in `{{DIR}}` (active staging dir). Use `--stage alias=/path/to/file` to avoid basename collisions. Any `console.log("AFFINITY_JSON:" + JSON.stringify(obj))` line is parsed into the JSON `result` field. |
| `inspect` | `affinity inspect <file>` | Loads `<file>` and dumps `title`, `dpi`, `spread_count`, and the full nested layer tree (`name`, `type`, `visible`, `opacity`, `bounds`, `text` for text layers, `children`) as JSON. |
| `render` | `affinity render <file> -o <preview.jpg> [--spread 0 \| --selection] [--dry]` | Fast visual QA render via MCP `render_spread` (`--spread` `0..=10000`, default `0`) or `render_selection` (`--selection`, mutually exclusive with `--spread`). Closes the opened doc cleanly on completion. |
| `export` | `affinity export <file> -o <out> [--format fmt] [--preset "<exact>"] [--layers] [--keep-open] [--dry]` | Exports using any of 10 built-in format shorthands (`png`, `jpg`/`jpeg`, `webp`, `svg`, `pdf`, `psd`, `tiff`/`tif`, `canva`, `exr`, `jxl`) or any of Affinity's 62 export presets (e.g. `"Canva Design"`, `"PSD (Final Cut Pro X)"`, `"OpenEXR 32-bit linear (layered)"`). With `--layers`, exports each top-level layer individually into `<out>` directory + `manifest.json`. |
| `template` | `affinity template <file.af> [--set Layer=Text ...] [--replace-img Layer=/path ...] [--batch variants.json] [-o <out\|out_dir>] [--format fmt --preset "<exact>" --af <out.af>] [--keep-open] [--dry]` | Single or batch variant generator. Updates text layers (`isTextNode`) and replaces image layers (`ImageNode` via `BitmapFill` or `RasterNode` via `createReplaceBitmapCommand`). Missing layers emit warnings with an `affinity inspect` hint. |
| `library` | `affinity library list \| read <title> \| save <title> (<script.js> \| -) [--desc\|--description "..."]` | Lists, reads, or saves reusable scripts directly in Affinity's Scripts Panel UI. |
| `macro` | `affinity macro <file> --import <macro.afmacro> -o <out> [--format fmt --preset "<exact>" --af <out.af>] [--keep-open] [--dry]` | Headlessly imports an `.afmacro` file and replays it via `DocumentCommand.createReplayMacro()`. |

#### `template --batch <variants.json>` Schema

Pass a JSON array of variant objects. CLI flags (`--set`, `--replace-img`, `--format`, `--preset`, `-o <out_dir>`) act as shared defaults that individual variants can override:

```json
[
  {
    "name": "variant-a",
    "out": "out/variant-a.png",
    "af": "out/variant-a.af",
    "format": "png",
    "preset": "PNG",
    "set": {
      "Headline": "NEW PRICE",
      "Subhead": "Save 40% today"
    },
    "replace_img": {
      "HeroPhoto": "/abs/path/hero-a.png"
    }
  }
]
```

If a variant omits `"out"`, pass `-o <out_dir>` on the CLI and outputs are written to `<out_dir>/<sanitized_name>.<ext>`.

---

## High-Impact Workflow Recipes

### 1. 2.5D Parallax Assets (`decompose` + `depth`)
Split a flat still into transparent foreground/subject/background RGBA cutouts (`manifest.json`) plus a matching depth map for video/WebGL parallax:
```bash
affinity decompose hero.png -o parallax_layers/ --af hero_decomposed.af
affinity depth hero.png -o parallax_layers/depth.png
```

### 2. Batch Thumbnails & Paid Social Ads (`inspect` → `template --batch` → `render`)
Design one master `.af` file, discover exact layer names, batch-render all A/B variants in one Affinity pass, and run visual QA:
```bash
affinity inspect master_thumb.af
affinity template master_thumb.af --batch variants.json -o out_ads/ --dry
affinity template master_thumb.af --batch variants.json -o out_ads/
affinity render out_ads/variant-a.af -o qa/variant-a-preview.jpg
```

### 3. 2D Asset → 3D Hero Prop (`gen-3d`)
Convert an existing illustration or text prompt into a rotatable 3D model inside `.af` with a PNG render preview:
```bash
affinity gen-3d prop.png -o prop_3d.af --png prop_3d_preview.png --timeout 360 --dry
affinity gen-3d --prompt "matte ceramic espresso cup on white studio sweep" -o cup_3d.af --png cup_3d.png
```

### 4. Clean Vector Icons & Logos (`gen-vector` or free `trace`)
Generate a scalable SVG from scratch or trace an existing raster mark with 0 credits:
```bash
# AI-generated vector (auto-detects native 3.4+ generateVector or 3.3.3 2-step fallback)
affinity gen-vector "minimalist geometric fox emblem" -o fox.svg --remove-bg --png fox_preview.png

# Free local vector trace on an existing bitmap
affinity trace logo_scan.png -o logo_clean.svg --edge 0.4 --tolerance 0.5
```

### 5. Local Photo Polish (0 Credits via `enhance`)
Chain local ML denoising, mixed-light correction, and auto-tone adjustments in a single pass:
```bash
affinity enhance raw_shot.png -o polished.png \
  --denoise 0.35,0.5 \
  --mixed-light 0.4,-0.15,true \
  --auto-wb --auto-contrast
```

---

## Environment Variables

| Variable | Legacy Fallback | Default | Description |
| :--- | :--- | :--- | :--- |
| `AFFINITY_MCP` | — | `http://localhost:6767` | Loopback MCP server URL (`http://` on `localhost`, `127.0.0.1`, or `[::1]` only). |
| `AFFINITY_TIMEOUT` | `STUDIO_AFFINITY_TIMEOUT` | `180` (`300` for `gen-3d`) | MCP I/O timeout in seconds (`1..=3600`). |
| `AFFINITY_STAGE_DIR` | `STUDIO_AFFINITY_STAGE_DIR` | `~/Desktop` | Override staging root directory (useful in tests or custom sandboxes). |
| `AFFINITY_LAUNCH_CMD` | `STUDIO_AFFINITY_LAUNCH_CMD` | OS app launcher | Custom shell command executed by `affinity launch`. |

---

## Safety, Privacy & Sandbox Rules

- **Privacy Guard**: `search_sdk_hints`, `add_sdk_hint`, and `report_sdk_issue` are hard-blocked inside `McpClient::call_tool` so local prompts/code are never uploaded to Canva. Always use `affinity docs` for local SDK reference.
- **Loopback-Only Transport**: `AFFINITY_MCP` rejects non-loopback hosts, non-HTTP schemes, and header-injection characters.
- **Clean Desktop Staging**: `StageDir` uses non-hidden temporary directories (`~/Desktop/affinity_stage_<pid>_<nonce>_<seq>`) required by Affinity's sandbox and automatically removes them on drop. Only `--keep-open` retains the staging folder so the open Affinity document remains valid.
- **Credit Discipline**: Always run `--dry` before credit-spending Gen AI calls, and prefer free local commands (`trace`, `enhance`, `template`, `render`, `export`, `macro`) whenever generative AI is not required.
