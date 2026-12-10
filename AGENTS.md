# AGENTS.md — AI Agent Integration Guide for `affinity-agents`

This document instructs AI coding and creative agents (**Claude Code**, **Antigravity (`agy`)**, **Codex CLI**, **OpenCode**, and custom MCP/CLI agents) how to install, invoke, inspect, and safely operate the `affinity` CLI.

---

## 1. Installing Binary & Agent Skill

Build the release binary once from this repository:

```bash
cargo build --release
```

Link the `affinity` binary onto `$PATH`:

```bash
mkdir -p ~/.local/bin
ln -sf "$(pwd)/target/release/affinity" ~/.local/bin/affinity
```

Register the included skill (`skills/affinity/SKILL.md`) for your agent platform:

| Agent Platform | Skill Installation Command |
| :--- | :--- |
| **Claude Code** | `ln -sfn "$(pwd)/skills/affinity" ~/.claude/skills/affinity` |
| **Antigravity (`agy`)** | `ln -sfn "$(pwd)/skills/affinity" ~/.gemini/config/skills/affinity` (or `~/.agents/skills/affinity`) |
| **Codex CLI** | `ln -sfn "$(pwd)/skills/affinity" ~/.codex/skills/affinity` |
| **OpenCode / Generic Agent** | `ln -sfn "$(pwd)/skills/affinity" ~/.agents/skills/affinity` (or point your agent's skill loader to `skills/affinity/SKILL.md`) |

Verify installation:

```bash
affinity --help
```

---

## 2. Standard Operating Protocol

Follow this exact sequence whenever automating Affinity:

1. **Check MCP & permissions first**:
   ```bash
   affinity status
   ```
   Inspect `connected`, `app_version`, `tools`, and `settings` (`EnableMCPServer`, `MCPCanvaAI`, `MCPFileSystem`, `MCPNetwork` on macOS).
2. **Launch Affinity if offline**:
   If `connected` is `false`, start Affinity quietly and wait for MCP SSE:
   ```bash
   affinity launch --wait 30
   ```
   If `launch` fails or `EnableMCPServer` is disabled, **stop and report the error + `fix` hint** to the user. Do not loop or retry blindly.
3. **Preview with `--dry` before spending credits (or running unfamiliar scripts)**:
   Every Canva Premium Gen AI command (`gen-image`, `gen-vector`, `gen-3d`, `edit`, `upscale`, `remove-bg`, `select-subject`, `decompose`, `depth`, `colourise`), as well as `run`, `render`, `export`, `template`, `macro`, `trace`, and `enhance`, accepts `--dry`.
   - `--dry` never connects to Affinity, never touches `~/Desktop`, and never spends credits.
   - Verify the `script` and `outputs` fields in the JSON response before executing live.
4. **Inspect before modifying templates**:
   Before calling `affinity template --set` or `--replace-img`, run `affinity inspect <file.af>` to retrieve exact layer names and confirm which layers are text nodes vs. image/raster nodes.
5. **Visual QA on outputs**:
   For `.af` files or batch templates, generate a quick visual preview with `affinity render <file> -o <preview.jpg>` (or inspect exported images directly) and verify the JSON response's `ok` field and `warnings` array.

---

## 3. JSON Output Contract vs. `--text` Mode

By default, **every command emits a single UTF-8 JSON object on stdout** (prefer default JSON mode when parsing programmatically; use `--text` only for human terminal summaries).

### Success Shape (Exit Code `0`)

```json
{
 "summary": "generated 1920x1080 image -> /path/to/out.png",
 "out": "/path/to/out.png",
 "width": 1920,
 "height": 1080,
 "preset": "PNG",
 "errors": [],
 "warnings": [],
 "ok": true
}
```

### Error Shape (Exit Code `1` = Runtime/MCP Error, `2` = Bad CLI Usage)

```json
{
 "errors": [
  {
   "msg": "Affinity permission denied: ...",
   "fix": "Open Affinity -> Settings -> Model Context Protocol and enable: ..."
  }
 ],
 "warnings": [],
 "ok": false
}
```

### Agent Parsing Rules
- Always check **both** exit code (`0`) and `.ok == true`.
- Note that `affinity status` returns `ok: true` with `"connected": false` and an actionable item in `.warnings` when Affinity is simply offline — check `.connected` before running commands.
- Always surface `.errors[].fix` and `.warnings[]` to the user when present (for example, `template` warns on `missing_layers`, and `--keep-open` warns with `stage_kept` so the user knows which staging directory to remove after closing Affinity).

---

## 4. Strict Guardrails for Agents

1. **Never Call Blocked Canva Privacy/Telemetry Tools**:
   Never invoke `search_sdk_hints`, `add_sdk_hint`, or `report_sdk_issue` (they upload data to Canva; `affinity` hard-blocks them in Rust). Use `affinity docs --list`, `affinity docs --search <q>`, or `affinity docs <topic>` for local SDK lookup.
2. **Never Write Scratch Files Directly on `~/Desktop`**:
   Affinity's JS sandbox restricts file access to non-hidden paths under `~/Desktop`, which `affinity` handles automatically via RAII `~/Desktop/affinity_stage_<pid>_<nonce>_<seq>/`. Pass normal workspace paths to `-o`, `--stage`, `--out`, and `--af`; let `affinity` handle staging and cleanup. Only pass `--keep-open` when the user explicitly wants to inspect/edit the open document in Affinity's GUI.
3. **Minimize Canva AI Credit Spend**:
   - Prefer **free local commands** (`trace`, `enhance`, `template`, `inspect`, `render`, `export`, `macro`, `run`) over Canva Premium Gen AI whenever AI generation is unnecessary.
   - Always run `--dry` first before running credit-spending commands.
   - Never silently re-run paid Gen AI commands in a retry loop on failure.
4. **Respect Platform & Session Failures**:
   - If Affinity is not installed, not logged in, headless/no GUI session, or MCP permissions are disabled, **stop immediately and report the exact status/error**.
   - On Affinity 3.3.3.5004, `gen-3d` (`doc.layerTo3DModel()`) over MCP can time out or hang inside Affinity; warn the user and recommend Affinity's interactive **Generate Image → 3D Model** panel if it stalls.
5. **Custom JS Scripts (`affinity run`)**:
   - Reference the staging directory using `{{DIR}}` and pass external files via `--stage [alias=]<file>` and retrieve outputs via `--out <stage_name>:<dest>`.
   - To return structured data from custom scripts, log `console.log("AFFINITY_JSON:" + JSON.stringify(payload));` — `affinity run` automatically parses it into the `.result` JSON field.
   - When writing `NewDocumentOptions` scripts, always set `opts.units = UnitType.Pixel;` **before** setting `opts.width` and `opts.height`.

---

## 5. Quick Command Reference for Agents

```bash
# 1. Health & startup
affinity status
affinity launch --wait 30
affinity docs --search export

# 2. Free local inspection, rendering, export & batch templates
affinity inspect master.af
affinity render master.af -o preview.jpg
affinity export master.af -o out.webp --format webp
affinity export master.af -o layers_out/ --layers
affinity template master.af --batch variants.json -o ads/
affinity trace sketch.png -o sketch.svg --edge 0.5 --tolerance 0.5
affinity enhance photo.png -o clean.png --denoise 0.3,0.4 --auto-wb

# 3. Credit-spending Gen AI (always preview with --dry first)
affinity gen-image "editorial studio product shot" -o hero.png --dry
affinity gen-vector "flat geometric crane icon" -o crane.svg --remove-bg --dry
affinity remove-bg product.png -o cutout.png --dry
affinity decompose scene.png -o layers/ --dry
affinity depth scene.png -o depth.png --dry
affinity upscale small.png -o large.png --scale 2.0 --dry
affinity edit hero.png "replace background with warm sandstone" -o hero_v2.png --dry
```
