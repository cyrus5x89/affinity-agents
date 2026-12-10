---
name: affinity
description: Drive Affinity 3.3.3 (Canva Premium + built-in MCP on localhost:6767) via the standalone `affinity` CLI for designed stills with words/layout, batch thumbnails/ads, Canva AI generation/editing/upscale/remove-bg/decompose/depth/3D, local ML enhance, vector trace, inspect/render/export, and reusable scripts. Use when the user asks for affinity, affinity studio, tách nền affinity, remove background, decompose layer, layer to 3d, tạo ảnh 3d affinity, generate vector, image trace, depth map, upscale, template .af, batch thumbnail, xuất file affinity, or affinity mcp.
---

# affinity

Standalone Rust CLI (`affinity`) driving Affinity 3.3.3's built-in MCP server (default `http://localhost:6767`, loopback dual-stack `::1` / `127.0.0.1`) with Canva Premium AI Studio unlocked. Automatically handles `~/Desktop` sandbox staging, cleanup, and `--dry` script previews. Run `affinity --help` (or `affinity help`) for full usage.

## Connection & Discovery

```bash
affinity --help | help                       # prints CLI usage
affinity status                              # alias: ping — checks app, MCP localhost:6767, version, open docs, macOS MCP perms
                                             # (EnableMCPServer, MCPCanvaAI, MCPFileSystem, MCPNetwork)
affinity launch [--wait 30]                  # starts /Applications/Affinity.app quietly (open -g -a) and waits for MCP SSE
affinity docs [--list | --search <q> | <topic>]
                                             # reads bundled JS SDK docs locally (commands.js, ts/commands.d.ts, document.js, exportconfig.js, dialog.js...)
```

## Canva Premium Gen AI (Spends Monthly Credits — Use `--dry` First)

Common flags on Gen AI commands (unless noted): `[--format fmt] [--preset "<exact>"] [--af <out.af>] [--keep-open] [--dry]`.
`--dpi N` applies only to document-creating commands (`gen-image`, `gen-vector`, `gen-3d`).
`--keep-open` preserves the staging folder (`stage_kept`) so Affinity's open document remains valid. Override MCP timeout via `AFFINITY_TIMEOUT=<sec>` (fallback `STUDIO_AFFINITY_TIMEOUT`; default `180`, `300` for `gen-3d`).

```bash
affinity gen-image "<prompt>" -o <out.png> [--width W --height H --dpi N --format fmt --preset "<exact>" --af <out.af> --keep-open --dry]
                                             # doc.generateImage (uses app's configured AI Quality, e.g. GPT Image 2 Premium)
affinity gen-vector "<prompt>" -o <out.svg> [--width W --height H --dpi N --edge 0.5 --tolerance 0.5 --remove-bg --png <out.png> --preset "<exact>" --af <out.af> --keep-open --dry]
                                             # no --format; auto-detects native generateVector on 3.4+, else 3.3.3 2-step:
                                             # generateImage -> [removeBackground] -> imageTrace -> SVG
affinity gen-3d (<input> | --prompt "<p>") -o <out.af> [--png <preview.png> --width W --height H --dpi N --timeout S --keep-open --dry]
                                             # no --format/--preset; doc.layerTo3DModel (rotatable 3D object in .af + PNG; default 300s timeout)
affinity edit <input> "<prompt>" -o <out.png> [--format fmt --preset "<exact>" --af <out.af> --keep-open --dry]
                                             # doc.generativeEditImage
affinity upscale <input> -o <out.png> [--scale 2.0 --format fmt --preset "<exact>" --af <out.af> --keep-open --dry]
                                             # doc.generativeUpscale (scale 1.0..4.0)
affinity remove-bg <input> -o <out.png> [--format fmt --preset "<exact>" --af <out.af> --keep-open --dry]
                                             # doc.removeBackground (unlocked on Premium)
affinity select-subject <input> -o <out.png> [--format fmt --preset "<exact>" --af <out.af> --keep-open --dry]
                                             # doc.selectSubject
affinity decompose <input> -o <out_dir> [--format fmt --preset "<exact>" --af <out.af> --keep-open --dry]
                                             # doc.decomposeLayer -> fg/subject/bg RGBA PNGs + manifest.json
affinity depth <input> -o <out.png> [--format fmt --preset "<exact>" --af <out.af> --keep-open --dry]
                                             # doc.detectDepth -> depth map for 2.5D parallax/DOF
affinity colourise <input> -o <out.png> [--format fmt --preset "<exact>" --af <out.af> --keep-open --dry]
                                             # aliases: colorise, colorize — doc.colourise
```

> **Affinity 3.3.3 Generate Image panel**: UI exposes Generation type (`Image` / `Vector` / `3D Model`) and AI Quality (`GPT Image 2 (Premium)`). Over MCP, `doc.generateImage` uses the app's configured AI Quality, while `gen-vector` auto-detects `generateVector` on 3.4+ and falls back cleanly on 3.3.3 to `generateImage` -> optional `removeBackground` -> `imageTrace` -> SVG. **Warning**: on Affinity 3.3.3.5004, `doc.layerTo3DModel()` (`gen-3d`) over MCP timed out at 180s and can hang the 3D job inside Affinity — use Affinity's interactive UI `Generate Image -> 3D Model` panel if headless `layerTo3DModel` stalls.

## Free / Local ML & Vector (0 Canva AI Credits)

```bash
affinity trace <input> -o <out.svg> [--edge 0.5 --tolerance 0.5 --format fmt --preset "<exact>" --af <out.af> --keep-open --dry]
                                             # doc.imageTrace
affinity enhance <input> -o <out.png> [--denoise <luma,chroma> --sdr-to-hdr <0..1> \
  --mixed-light <strength,temp[,preserve]> --auto-color|--auto-colour --auto-contrast --auto-levels --auto-wb \
  --format fmt --preset "<exact>" --af <out.af> --keep-open --dry]
                                             # rasterMLDenoise, rasterSDRToHDR, mixedLightCorrection (3rd arg optional bool), rasterAuto*
```

## High-Productivity Automation

```bash
affinity run (<script.js> | -) [--var KEY=VAL ...] [--stage <file> ...] [--out <name>:<dest> ...] [--dry]
                                             # runs any Affinity JS script with automatic ~/Desktop staging & cleanup
affinity inspect <file>                      # dumps spreads, named layer tree, bounds, visibility, and text content as JSON
affinity render <file> -o <preview.jpg> [--spread 0 | --selection] [--dry]
                                             # instant visual QA JPEG via MCP render_spread / render_selection
affinity export <file> -o <out> [--format png|jpg|webp|svg|pdf|psd|tiff|canva|exr|jxl] [--preset "<exact>"] [--layers] [--keep-open] [--dry]
                                             # supports Affinity's 62 export presets ("Canva Design", "PSD (Final Cut Pro X)",
                                             # "OpenEXR 32-bit linear (layered)", "SVG (for export)", ...)
affinity template <file.af> [--set Layer=Text ...] [--replace-img Layer=/path ...] [--batch variants.json] -o <out> [--format fmt --preset "<exact>" --af <out.af>] [--keep-open] [--dry]
                                             # 1-command A/B thumbnail & paid-social ad variant generator
affinity library list | read <title> | save <title> (<script.js> | -) [--desc "..."]
                                             # --desc (also --description, defaults to "") saves reusable scripts into Affinity's Scripts Panel UI
affinity macro <file> --import <macro.afmacro> -o <out> [--format fmt --preset "<exact>" --af <out.af>] [--keep-open] [--dry]
                                             # headless Affinity macro replay
```

### `template --batch <variants.json>` Schema

JSON array of variant objects:

```json
[
  {
    "name": "variant-a",
    "out": "out/variant-a.png",
    "af": "out/variant-a.af",
    "format": "png",
    "preset": "PNG",
    "set": { "Headline": "NEW PRICE", "Subhead": "Save 40% today" },
    "replace_img": { "HeroPhoto": "/abs/path/hero-a.png" }
  }
]
```

## High-Impact Workflows

1. **2.5D Parallax**: run `decompose` + `depth` on a flat scene -> instant foreground/subject/background RGBA cutouts (`manifest.json`) + matching depth map.
2. **Batch YouTube Thumbnails & Paid Social Ads**: design the `.af` master once, then generate 10 headline/copy/image variants in seconds via `template --batch variants.json`, and QA with `render`.
3. **2D Asset -> 3D Hero Prop**: run `gen-3d` from a still or `--prompt` -> true rotatable 3D model inside `.af` plus PNG render preview.
4. **Clean Vector Icons & Logos**: run `gen-vector` (or `trace` on an existing bitmap) -> native editable SVG paths without manual pen work.

## Rules & Constraints

- **Privacy**: NEVER call `search_sdk_hints`, `add_sdk_hint`, or `report_sdk_issue` (they upload data to Canva). Use `affinity docs` for local SDK lookup.
- **Sandbox**: Affinity JS only reads/writes non-hidden paths inside `~/Desktop` — `affinity` stages into `~/Desktop/affinity_stage_<pid>_<nonce>/` and cleans up automatically unless `--keep-open` is passed (`stage_kept`). Do not leave scratch files on Desktop.
- **Credits**: Canva Premium AI commands spend monthly Canva AI credits. Always pass `--dry` first to inspect generated JS before spending credits, and prefer free local `trace`, `enhance`, `template`, `render`, and `export` when AI is not needed.
- **Fallback**: If Affinity cannot open (not installed, nobody logged in, or headless), report the MCP status error and stop rather than retrying silently.
