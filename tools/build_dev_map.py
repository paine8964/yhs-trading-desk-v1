"""Generate an interactive n8n/Obsidian-style node canvas + transcript replay for YHS Trading Desk.

Reads:
  - ROADMAP.md (modules, Build/Learn status, 30s guide, self-check)
  - docs/knowledge/*.md (cross-module mindset/architecture cards)
  - docs/decisions/*.md (practice ADR pitfall cards)
  - git log (commits, changed files, Agy-Conversation / YHS-* trailers)
  - ~/.gemini/antigravity/brain/<id>/.system_generated/logs/transcript.jsonl
    (for built-in conversation context replay; API keys automatically redacted)

Outputs:
  - data_lake/dev_map.html (gitignored, self-contained, zero external CDN)
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
ROADMAP_PATH = REPO_ROOT / "ROADMAP.md"
KNOWLEDGE_DIR = REPO_ROOT / "docs" / "knowledge"
DECISIONS_DIR = REPO_ROOT / "docs" / "decisions"
BRAIN_DIR = Path.home() / ".gemini" / "antigravity" / "brain"
DEFAULT_OUTPUT = REPO_ROOT / "data_lake" / "dev_map.html"

DATA_EDGES: list[dict[str, str]] = [
    {"from": "nightwatch", "to": "collector", "label": "2x WS + REST"},
    {"from": "collector", "to": "relay", "label": "内存非阻塞扇出"},
    {"from": "relay", "to": "core", "label": "HUB_URL (WS/HTTP)"},
    {"from": "relay", "to": "web", "label": "0 配额实时流"},
    {"from": "core", "to": "web", "label": "K线 / GEX / ICT"},
    {"from": "core", "to": "apps", "label": "特征与信号"},
    {"from": "core", "to": "context_simulator", "label": "期权硬边界"},
    {"from": "intel", "to": "context_simulator", "label": "大V / 官方 / 日历"},
    {"from": "context_simulator", "to": "web", "label": "概率路径树"},
]

# Default canvas coordinates (x, y) for clean left-to-right Obsidian/n8n layout
DEFAULT_POSITIONS: dict[str, tuple[int, int]] = {
    "nightwatch": (60, 120),
    "collector": (360, 120),
    "relay": (660, 120),
    "core": (960, 120),
    "apps": (1270, 50),
    "web": (1560, 140),
    "intel": (660, 360),
    "context_simulator": (1270, 290),
}

HOST_GROUPS: list[dict[str, Any]] = [
    {
        "id": "grp-dell",
        "label": "Dell 8G Windows · 采集与哑管道区 (<150MB 常驻)",
        "x": 330,
        "y": 55,
        "w": 600,
        "h": 215,
        "color": "rgba(56, 189, 248, 0.08)",
        "border": "rgba(56, 189, 248, 0.35)",
    },
    {
        "id": "grp-mac",
        "label": "Mac 16G / 未来 Mac Mini · 实时计算、看盘与 AI 推演区",
        "x": 935,
        "y": 15,
        "w": 900,
        "h": 445,
        "color": "rgba(167, 139, 250, 0.07)",
        "border": "rgba(167, 139, 250, 0.35)",
    },
]

SECRET_RE = re.compile(r"sk_live_[A-Za-z0-9_\-]{6,}")


def _redact_secrets(text: str) -> str:
    return SECRET_RE.sub("sk_live_***REDACTED***", text)


def _parse_frontmatter(text: str) -> tuple[dict[str, Any], str]:
    if not text.startswith("---\n"):
        return {}, text
    end = text.find("\n---\n", 4)
    if end == -1:
        return {}, text

    raw_meta = text[4:end]
    body = text[end + 5 :].strip()
    meta: dict[str, Any] = {}
    for line in raw_meta.splitlines():
        if ":" not in line:
            continue
        key, val = line.split(":", 1)
        key = key.strip()
        val = val.strip()
        if val.startswith("[") and val.endswith("]"):
            meta[key] = [
                x.strip().strip("'\"") for x in val[1:-1].split(",") if x.strip()
            ]
        else:
            meta[key] = val.strip("'\"")
    return meta, body


def _load_cards(folder: Path, kind: str) -> list[dict[str, Any]]:
    cards: list[dict[str, Any]] = []
    if not folder.exists():
        return cards
    for md_path in sorted(folder.glob("*.md")):
        raw = md_path.read_text(encoding="utf-8")
        meta, body = _parse_frontmatter(raw)
        cards.append(
            {
                "id": meta.get("id", md_path.stem),
                "kind": kind,
                "title": meta.get("title", md_path.stem),
                "date": meta.get("date", ""),
                "modules": meta.get("modules", []),
                "commits": meta.get("commits", []),
                "conversations": meta.get("conversations", []),
                "file": md_path.relative_to(REPO_ROOT).as_posix(),
                "body": body,
            }
        )
    return cards


def _count_module_code(rel_path: str) -> dict[str, Any]:
    clean = rel_path.strip().strip("`")
    target = REPO_ROOT / clean
    files: list[dict[str, Any]] = []
    total_lines = 0
    if target.is_file():
        lines = len(target.read_text(encoding="utf-8", errors="replace").splitlines())
        files.append({"path": clean, "lines": lines})
        total_lines = lines
    elif target.is_dir():
        for py in sorted(target.rglob("*.py")):
            if "__pycache__" in py.parts:
                continue
            lines = len(py.read_text(encoding="utf-8", errors="replace").splitlines())
            files.append({"path": py.relative_to(REPO_ROOT).as_posix(), "lines": lines})
            total_lines += lines
    return {"file_count": len(files), "total_lines": total_lines, "files": files}


def _parse_roadmap() -> list[dict[str, Any]]:
    if not ROADMAP_PATH.exists():
        return []
    text = ROADMAP_PATH.read_text(encoding="utf-8")
    modules: dict[str, dict[str, Any]] = {}

    table_row_re = re.compile(
        r"^\|\s*`([^`]+)`\s*\|\s*([^|]+)\|\s*([^|]+)\|\s*([^|]+)\|\s*\[([xX ])\]\s*\|\s*\[([xX ])\]\s*\|\s*([^|]+)\|\s*`?([^|`]+)`?\s*\|$"
    )
    for line in text.splitlines():
        m = table_row_re.match(line.strip())
        if not m:
            continue
        mod_id, phase, name, host, build_c, learn_c, version, rel_path = m.groups()
        x, y = DEFAULT_POSITIONS.get(mod_id, (660, 500))
        modules[mod_id] = {
            "id": mod_id,
            "phase": phase.strip(),
            "name": name.strip(),
            "host": host.strip(),
            "build_done": build_c.lower() == "x",
            "learn_done": learn_c.lower() == "x",
            "version": version.strip(),
            "path": rel_path.strip(),
            "x": x,
            "y": y,
            "code_stats": _count_module_code(rel_path.strip()),
            "detail_md": "",
            "conversations": [],
            "self_check": [],
        }

    sections = re.split(r"(?m)^###\s+`([^`]+)`[^\n]*\n", text)
    for idx in range(1, len(sections), 2):
        mod_id = sections[idx].strip()
        body = sections[idx + 1].strip() if idx + 1 < len(sections) else ""
        if mod_id not in modules:
            continue
        modules[mod_id]["detail_md"] = body
        convs = re.findall(r"\[([^\]]+)\]\(conversation://([a-f0-9-]+)\)", body)
        modules[mod_id]["conversations"] = [
            {"label": lbl, "id": cid} for lbl, cid in convs
        ]
        qa_items: list[dict[str, str]] = []
        lines_list = body.splitlines()
        i = 0
        while i < len(lines_list):
            qm = re.match(r"^\s*\d+\.\s+(.+)$", lines_list[i])
            if qm:
                question = qm.group(1).strip()
                answer = ""
                if i + 1 < len(lines_list):
                    am = re.match(r"^\s*-\s*\*\*参考答案\*\*\s*[:：]\s*(.+)$", lines_list[i + 1])
                    if am:
                        answer = am.group(1).strip()
                        i += 1
                qa_items.append({"q": question, "a": answer})
            i += 1
        modules[mod_id]["self_check"] = qa_items

    return list(modules.values())


def _load_git_history(limit: int = 40) -> list[dict[str, Any]]:
    try:
        out = subprocess.check_output(
            [
                "git",
                "log",
                f"-n{limit}",
                "--reverse",
                "--date=short",
                "--pretty=format:===COMMIT===%n%h%n%ad%n%s%n%b%n===FILES===",
                "--name-only",
            ],
            cwd=REPO_ROOT,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
    except Exception:
        return []

    known_mods = set(DEFAULT_POSITIONS.keys())
    commits: list[dict[str, Any]] = []
    for block in out.split("===COMMIT==="):
        block = block.strip()
        if not block:
            continue
        meta_part, _, files_part = block.partition("===FILES===")
        lines = meta_part.splitlines()
        if len(lines) < 3:
            continue
        short_hash, date_str, subject = lines[0].strip(), lines[1].strip(), lines[2].strip()
        trailers: dict[str, str] = {}
        for bl in lines[3:]:
            for key in ("Agy-Conversation", "YHS-Module", "YHS-Intent"):
                if bl.lower().startswith(f"{key.lower()}:"):
                    trailers[key] = bl.split(":", 1)[1].strip()

        files = [f.strip() for f in files_part.splitlines() if f.strip()]
        touched_modules = sorted(
            {f.split("/", 1)[0] for f in files if "/" in f and f.split("/", 1)[0] in known_mods}
        )
        commits.append(
            {
                "hash": short_hash,
                "date": date_str,
                "subject": subject,
                "files": files,
                "touched_modules": touched_modules,
                "trailers": trailers,
            }
        )
    return commits


def _extract_user_text(raw: str) -> str:
    m = re.search(r"<USER_REQUEST>\s*(.*?)\s*</USER_REQUEST>", raw, re.DOTALL)
    text = m.group(1) if m else raw
    return _redact_secrets(text.strip())


def _load_transcript(conv_id: str, label: str = "") -> dict[str, Any] | None:
    path = BRAIN_DIR / conv_id / ".system_generated" / "logs" / "transcript.jsonl"
    try:
        if not path.exists():
            return None
        raw_lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return None

    turns: list[dict[str, Any]] = []
    current_turn: dict[str, Any] | None = None

    for line in raw_lines:
        line = line.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            continue

        evt_type = obj.get("type")
        created_at = str(obj.get("created_at", ""))[:16].replace("T", " ")

        if evt_type == "USER_INPUT":
            user_text = _extract_user_text(str(obj.get("content", "")))
            if not user_text:
                continue
            current_turn = {
                "turn": len(turns) + 1,
                "time": created_at,
                "user": user_text[:2000],
                "assistant": "",
            }
            turns.append(current_turn)
        elif evt_type == "PLANNER_RESPONSE" and current_turn is not None:
            content = str(obj.get("content", "")).strip()
            if content:
                cleaned = _redact_secrets(content)
                if current_turn["assistant"]:
                    current_turn["assistant"] += "\n\n---\n\n" + cleaned
                else:
                    current_turn["assistant"] = cleaned

    # Keep assistant replies concise enough for snappy single-file HTML
    for t in turns:
        if len(t["assistant"]) > 4500:
            t["assistant"] = t["assistant"][:4500] + "\n\n…（内容较长，已截断）"

    return {
        "id": conv_id,
        "label": label or f"对话 {conv_id[:8]}",
        "turn_count": len(turns),
        "turns": turns,
    }


def _collect_transcripts(
    modules: list[dict[str, Any]],
    knowledge: list[dict[str, Any]],
    decisions: list[dict[str, Any]],
    commits: list[dict[str, Any]],
) -> dict[str, Any]:
    id_to_label: dict[str, str] = {}
    for m in modules:
        for c in m.get("conversations", []):
            id_to_label.setdefault(c["id"], c["label"])
    for card in (*knowledge, *decisions):
        for cid in card.get("conversations", []):
            id_to_label.setdefault(cid, f"对话 {cid[:8]}")
    for cm in commits:
        cid = cm.get("trailers", {}).get("Agy-Conversation")
        if cid:
            id_to_label.setdefault(cid, f"Commit {cm['hash']} 对话")

    transcripts: dict[str, Any] = {}
    for cid, label in id_to_label.items():
        loaded = _load_transcript(cid, label)
        if loaded is not None:
            transcripts[cid] = loaded
    return transcripts


def _build_html(payload: dict[str, Any]) -> str:
    data_json = json.dumps(payload, ensure_ascii=False).replace("</", "<\\/")
    return rf"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>YHS Trading Desk — 交互式节点画布 &amp; 原对话上下文回放</title>
<style>
  :root {{
    --bg: #080d1a;
    --panel: #0f172a;
    --panel-2: #162038;
    --border: #253459;
    --text: #e6eefc;
    --muted: #90a2c7;
    --green: #22c55e;
    --amber: #f59e0b;
    --slate: #64748b;
    --cyan: #38bdf8;
    --purple: #a78bfa;
  }}
  * {{ box-sizing: border-box; }}
  body {{
    margin: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
    background: var(--bg); color: var(--text); height: 100vh; overflow: hidden;
    display: flex; flex-direction: column;
  }}
  header {{
    display: flex; align-items: center; justify-content: space-between; flex-wrap: wrap;
    gap: 10px; padding: 10px 18px; background: var(--panel); border-bottom: 1px solid var(--border);
    z-index: 20;
  }}
  .brand {{ display: flex; align-items: baseline; gap: 10px; }}
  .brand h1 {{ margin: 0; font-size: 16px; }}
  .brand small {{ color: var(--muted); font-size: 11px; }}
  .controls {{ display: flex; align-items: center; gap: 6px; flex-wrap: wrap; }}
  .btn {{
    padding: 6px 11px; border-radius: 7px; border: 1px solid var(--border);
    background: var(--panel-2); color: var(--text); cursor: pointer; font-size: 12px;
    transition: all .12s;
  }}
  .btn:hover {{ border-color: var(--cyan); }}
  .btn.active {{ background: var(--cyan); color: #061221; border-color: var(--cyan); font-weight: 600; }}
  .workspace {{
    flex: 1; display: flex; min-height: 0; overflow: hidden;
  }}
  .left-rail {{
    width: 260px; min-width: 170px; max-width: 520px; flex-shrink: 0;
    background: var(--panel); display: flex; flex-direction: column; min-height: 0;
  }}
  .resizer {{
    width: 5px; flex-shrink: 0; cursor: col-resize; background: var(--border);
    transition: background .15s; position: relative; z-index: 16;
  }}
  .resizer:hover, .resizer.dragging {{ background: var(--cyan); }}
  .stage {{ flex: 1; min-width: 240px; }}
  .drawer {{
    width: 420px; min-width: 260px; max-width: 760px; flex-shrink: 0;
  }}
  .rail-head {{
    padding: 10px 12px; border-bottom: 1px solid var(--border);
    font-size: 12px; font-weight: 600; color: var(--cyan);
    display: flex; justify-content: space-between; align-items: center;
  }}
  .rail-list {{ flex: 1; overflow-y: auto; padding: 10px; display: flex; flex-direction: column; gap: 8px; }}
  .kcard {{
    background: var(--panel-2); border: 1px solid var(--border); border-radius: 9px;
    padding: 9px 10px; cursor: pointer; transition: all .15s;
  }}
  .kcard:hover, .kcard.active {{ border-color: var(--purple); box-shadow: 0 0 0 2px rgba(167,139,250,.22); }}
  .kcard .tag {{ font-size: 10px; color: var(--purple); font-weight: 600; }}
  .kcard .title {{ font-size: 12px; font-weight: 600; margin: 3px 0 5px; line-height: 1.35; }}

  /* Center: Infinite Canvas */
  .stage {{
    position: relative; overflow: hidden; cursor: grab;
    background-color: var(--bg);
    background-image: radial-gradient(rgba(148, 163, 184, 0.22) 1px, transparent 1px);
    background-size: 24px 24px;
  }}
  .stage.panning {{ cursor: grabbing; }}
  .viewport {{
    position: absolute; left: 0; top: 0; width: 2200px; height: 900px;
    transform-origin: 0 0;
  }}
  svg.edges-layer {{
    position: absolute; left: 0; top: 0; width: 100%; height: 100%; pointer-events: none; overflow: visible;
  }}
  .edge-path {{
    fill: none; stroke: #475569; stroke-width: 2; transition: stroke .15s, opacity .15s;
  }}
  .edge-path.live {{
    stroke: var(--cyan); stroke-width: 2.5; stroke-dasharray: 7 5;
    animation: flow 1.1s linear infinite;
  }}
  .edge-path.highlighted {{ stroke: var(--purple); stroke-width: 3; }}
  .edge-path.dimmed {{ opacity: .18; }}
  @keyframes flow {{ to {{ stroke-dashoffset: -24; }} }}
  .edge-label-bg {{ fill: #0d152a; stroke: #26345f; stroke-width: 1; rx: 6; }}
  .edge-label-txt {{ fill: #94a3b8; font-size: 10px; text-anchor: middle; dominant-baseline: central; }}

  .group-box {{
    position: absolute; border-radius: 14px; border: 1.5px dashed; pointer-events: none;
  }}
  .group-label {{
    position: absolute; left: 12px; top: 8px; font-size: 11px; font-weight: 600; color: var(--muted);
  }}

  .node {{
    position: absolute; width: 220px; background: var(--panel);
    border: 1.5px solid var(--border); border-radius: 12px; padding: 11px 12px;
    cursor: pointer; user-select: none; box-shadow: 0 8px 22px rgba(0,0,0,.35);
    transition: border-color .15s, box-shadow .15s, opacity .15s;
  }}
  .node:hover {{ border-color: var(--cyan); }}
  .node.selected {{ border-color: var(--cyan); box-shadow: 0 0 0 3px rgba(56,189,248,.28), 0 10px 26px rgba(0,0,0,.45); }}
  .node.highlighted {{ border-color: var(--purple); box-shadow: 0 0 18px rgba(167,139,250,.48); }}
  .node.dimmed {{ opacity: .28; }}
  .port {{
    position: absolute; width: 9px; height: 9px; border-radius: 50%;
    background: var(--cyan); border: 2px solid var(--panel); top: 50%; transform: translateY(-50%);
  }}
  .port.in {{ left: -5px; }}
  .port.out {{ right: -5px; }}
  .node-head {{ display: flex; align-items: center; justify-content: space-between; gap: 6px; }}
  .node-id {{ font-weight: 700; font-size: 13px; display: flex; align-items: center; gap: 6px; }}
  .node-name {{ font-size: 11.5px; color: var(--muted); margin: 5px 0 8px; line-height: 1.35; }}
  .dot {{ display: inline-block; width: 8px; height: 8px; border-radius: 50%; }}
  .dot.green {{ background: var(--green); box-shadow: 0 0 8px var(--green); }}
  .dot.amber {{ background: var(--amber); box-shadow: 0 0 8px var(--amber); }}
  .dot.slate {{ background: var(--slate); }}
  .dot.cyan {{ background: var(--cyan); box-shadow: 0 0 8px var(--cyan); }}
  .badges {{ display: flex; flex-wrap: wrap; gap: 4px; }}
  .badge {{
    font-size: 10px; padding: 2px 6px; border-radius: 999px;
    background: rgba(255,255,255,.06); color: var(--text); border: 1px solid var(--border);
  }}
  .badge.ok {{ background: rgba(34,197,94,.16); border-color: rgba(34,197,94,.45); color: #86efac; }}
  .badge.debt {{ background: rgba(245,158,11,.16); border-color: rgba(245,158,11,.45); color: #fcd34d; }}
  .badge.host {{ background: rgba(56,189,248,.12); border-color: rgba(56,189,248,.35); color: #7dd3fc; }}

  .canvas-hud {{
    position: absolute; left: 14px; bottom: 14px; z-index: 15;
    display: flex; gap: 8px; align-items: center; flex-wrap: wrap;
    background: rgba(15,23,42,.92); border: 1px solid var(--border);
    border-radius: 10px; padding: 7px 12px; font-size: 11px; color: var(--muted);
  }}
  .timeline-bar {{
    position: absolute; left: 14px; top: 14px; right: 14px; z-index: 15;
    background: rgba(15,23,42,.95); border: 1px solid var(--cyan); border-radius: 10px;
    padding: 10px 14px; display: none;
  }}
  .timeline-bar.open {{ display: block; }}
  .slider-row {{ display: flex; align-items: center; gap: 12px; margin-top: 6px; }}
  .slider-row input {{ flex: 1; accent-color: var(--cyan); }}

  /* Right inspector drawer */
  .drawer {{
    background: var(--panel); border-left: 1px solid var(--border);
    overflow-y: auto; padding: 14px 16px; min-height: 0;
  }}
  .drawer h2 {{ margin: 0 0 6px; font-size: 15px; }}
  .section-title {{
    margin: 14px 0 7px; font-size: 11.5px; color: var(--cyan); font-weight: 600;
    text-transform: uppercase; letter-spacing: .4px;
  }}
  .drawer pre {{
    white-space: pre-wrap; word-break: break-word; font-size: 12px; line-height: 1.55;
    background: #0a1020; border: 1px solid var(--border); border-radius: 8px;
    padding: 10px; color: #cbd5e1; font-family: inherit; margin: 0;
  }}
  .file-pill {{
    display: inline-block; font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
    font-size: 11px; padding: 2px 7px; margin: 2px 4px 2px 0; border-radius: 6px;
    background: rgba(255,255,255,.06); border: 1px solid var(--border);
  }}
  .link-row {{
    display: flex; align-items: center; justify-content: space-between; gap: 8px;
    padding: 7px 9px; margin-top: 6px; border-radius: 8px;
    background: rgba(56,189,248,.08); border: 1px solid rgba(56,189,248,.28); font-size: 12px;
  }}
  .link-row.clickable {{ cursor: pointer; }}
  .link-row.clickable:hover {{ background: rgba(56,189,248,.18); }}
  .check-card {{
    margin-top: 7px; border-radius: 8px; background: rgba(255,255,255,.03);
    border: 1px solid var(--border); padding: 8px 10px; font-size: 12px;
  }}
  .check-top {{ display: flex; gap: 8px; align-items: flex-start; justify-content: space-between; }}
  .check-top label {{ display: flex; gap: 7px; align-items: flex-start; cursor: pointer; flex: 1; }}
  .ans-toggle {{
    font-size: 11px; padding: 2px 8px; border-radius: 6px; border: 1px solid rgba(56,189,248,.4);
    background: rgba(56,189,248,.1); color: var(--cyan); cursor: pointer; white-space: nowrap;
  }}
  .ans-toggle:hover {{ background: rgba(56,189,248,.22); }}
  .ans-box {{
    display: none; margin-top: 8px; padding: 8px 10px; border-radius: 6px;
    background: rgba(34,197,94,.08); border-left: 3px solid var(--green);
    color: #d1fae5; font-size: 12px; line-height: 1.5;
  }}
  .ans-box.open {{ display: block; }}

  /* Git Commit Chain in Drawer */
  .git-chain {{
    position: relative; padding-left: 20px; margin-top: 6px;
  }}
  .git-chain::before {{
    content: ""; position: absolute; left: 6px; top: 8px; bottom: 8px;
    width: 2px; background: linear-gradient(180deg, var(--cyan), var(--purple));
    opacity: .65;
  }}
  .git-node {{
    position: relative; margin-bottom: 10px; padding: 8px 10px; border-radius: 8px;
    background: var(--panel-2); border: 1px solid var(--border); cursor: pointer;
    transition: border-color .15s;
  }}
  .git-node:hover {{ border-color: var(--cyan); }}
  .git-node::before {{
    content: ""; position: absolute; left: -19px; top: 13px;
    width: 10px; height: 10px; border-radius: 50%;
    background: var(--cyan); border: 2px solid var(--panel);
    box-shadow: 0 0 8px rgba(56,189,248,.65);
  }}
  .git-node.head::before {{ background: var(--green); box-shadow: 0 0 10px var(--green); }}
  .git-node-head {{ display: flex; justify-content: space-between; align-items: center; gap: 6px; font-size: 11px; }}
  .git-hash {{ font-family: ui-monospace, SFMono-Regular, Menlo, monospace; color: var(--cyan); font-weight: 700; }}
  .git-msg {{ font-size: 12px; margin-top: 4px; color: var(--text); }}
  .git-extra {{ display: none; margin-top: 7px; padding-top: 7px; border-top: 1px dashed var(--border); font-size: 11px; }}
  .git-node.expanded .git-extra {{ display: block; }}

  /* Built-in Transcript Replay Modal */
  .modal-backdrop {{
    position: fixed; inset: 0; background: rgba(4, 8, 18, 0.78); backdrop-filter: blur(4px);
    z-index: 50; display: none; align-items: center; justify-content: center; padding: 24px;
  }}
  .modal-backdrop.open {{ display: flex; }}
  .modal {{
    width: min(1100px, 95vw); height: min(84vh, 820px);
    background: var(--panel); border: 1px solid var(--cyan); border-radius: 14px;
    display: flex; flex-direction: column; overflow: hidden; box-shadow: 0 24px 60px rgba(0,0,0,.65);
  }}
  .modal-head {{
    padding: 12px 16px; border-bottom: 1px solid var(--border);
    display: flex; align-items: center; justify-content: space-between; gap: 12px;
  }}
  .modal-search {{
    flex: 1; max-width: 320px; padding: 6px 10px; border-radius: 7px;
    border: 1px solid var(--border); background: #0a1020; color: var(--text); font-size: 12px;
  }}
  .modal-body {{ flex: 1; display: grid; grid-template-columns: 270px 1fr; min-height: 0; }}
  .turn-list {{
    border-right: 1px solid var(--border); overflow-y: auto; padding: 10px;
    display: flex; flex-direction: column; gap: 6px;
  }}
  .turn-nav {{
    padding: 8px 10px; border-radius: 8px; border: 1px solid var(--border);
    background: var(--panel-2); cursor: pointer; font-size: 11.5px; text-align: left; color: var(--text);
  }}
  .turn-nav:hover, .turn-nav.active {{ border-color: var(--cyan); background: rgba(56,189,248,.14); }}
  .turn-nav .meta {{ font-size: 10px; color: var(--muted); margin-bottom: 3px; }}
  .turn-detail {{ overflow-y: auto; padding: 16px 20px; display: flex; flex-direction: column; gap: 14px; }}
  .bubble {{
    border-radius: 10px; padding: 12px 15px; font-size: 13px; line-height: 1.65;
    word-break: break-word;
  }}
  .bubble.user {{ background: rgba(56,189,248,.11); border: 1px solid rgba(56,189,248,.35); }}
  .bubble.ai {{ background: #0a1020; border: 1px solid var(--border); }}
  .bubble-label {{ font-size: 11px; font-weight: 700; margin-bottom: 8px; color: var(--cyan); }}

  /* Rich Markdown Typography */
  .md-body {{ font-size: 12.5px; line-height: 1.65; color: #dbe5f7; }}
  .md-box {{
    background: #0a1020; border: 1px solid var(--border); border-radius: 8px; padding: 11px 13px;
  }}
  .md-body h1, .md-body h2, .md-body h3, .md-body h4 {{
    margin: 12px 0 6px; color: #f8fafc; line-height: 1.35;
  }}
  .md-body h1 {{ font-size: 16px; border-bottom: 1px solid var(--border); padding-bottom: 4px; }}
  .md-body h2 {{ font-size: 14.5px; color: var(--cyan); }}
  .md-body h3 {{ font-size: 13.5px; color: #c4b5fd; }}
  .md-body h4 {{ font-size: 13px; }}
  .md-body p {{ margin: 6px 0; }}
  .md-body ul, .md-body ol {{ margin: 6px 0; padding-left: 20px; }}
  .md-body li {{ margin: 3px 0; }}
  .md-body hr {{ border: none; border-top: 1px dashed var(--border); margin: 12px 0; }}
  .md-body blockquote {{
    margin: 8px 0; padding: 6px 12px; border-left: 3px solid var(--cyan);
    background: rgba(56,189,248,.07); color: #cbd5e1; border-radius: 0 6px 6px 0;
  }}
  .md-body code {{
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 11.5px;
    background: rgba(148,163,184,.16); color: #7dd3fc; padding: 1px 5px; border-radius: 4px;
  }}
  .md-body pre.md-code {{
    margin: 8px 0; padding: 10px 12px; border-radius: 8px; overflow-x: auto;
    background: #050914; border: 1px solid var(--border);
  }}
  .md-body pre.md-code code {{
    background: transparent; color: #cbd5e1; padding: 0; font-size: 11.5px; line-height: 1.5;
  }}
  .md-body table {{
    width: 100%; border-collapse: collapse; margin: 8px 0; font-size: 12px;
  }}
  .md-body th, .md-body td {{
    border: 1px solid var(--border); padding: 6px 8px; text-align: left; vertical-align: top;
  }}
  .md-body th {{ background: rgba(56,189,248,.12); color: #e2e8f0; font-weight: 600; }}
  .md-body a {{ color: var(--cyan); text-decoration: underline; cursor: pointer; }}
  .md-body strong {{ color: #f8fafc; }}
</style>
</head>
<body>
<header>
  <div class="brand">
    <h1>YHS Trading Desk — 交互式节点画布</h1>
    <small id="kpi-summary"></small>
  </div>
  <div class="controls">
    <button class="btn" id="btn-fit">适配画布</button>
    <button class="btn" id="btn-zoom-in">放大 +</button>
    <button class="btn" id="btn-zoom-out">缩小 -</button>
    <button class="btn" id="btn-reset-pos">重置节点位置</button>
    <button class="btn" id="btn-timeline">Git 时间机器滑块</button>
  </div>
</header>

<div class="workspace">
  <aside class="left-rail" id="left-rail">
    <div class="rail-head">
      <span>思维卡 &amp; 踩坑 ADR</span>
      <button class="btn" id="btn-clear-hl" style="padding:2px 7px;font-size:11px;">清除高亮</button>
    </div>
    <div class="rail-list" id="cards-list"></div>
  </aside>

  <div class="resizer" id="resizer-left" title="左右拖动调整侧边栏宽度"></div>

  <section class="stage" id="stage">
    <div class="timeline-bar" id="timeline-bar">
      <div style="display:flex;justify-content:space-between;align-items:center;">
        <strong style="font-size:12px;color:var(--cyan);">Git 时间机器：拖动滑块回放每次演进触碰的模块</strong>
        <span id="tl-meta" style="font-size:12px;color:var(--text);"></span>
      </div>
      <div class="slider-row">
        <input type="range" id="tl-slider" min="0" max="0" value="0" />
        <button class="btn" id="tl-close">关闭</button>
      </div>
    </div>

    <div class="viewport" id="viewport">
      <div id="groups-layer"></div>
      <svg class="edges-layer" id="edges-svg">
        <defs>
          <marker id="arrow" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
            <path d="M 0 1 L 10 5 L 0 9 z" fill="#64748b" />
          </marker>
          <marker id="arrow-live" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
            <path d="M 0 1 L 10 5 L 0 9 z" fill="#38bdf8" />
          </marker>
          <marker id="arrow-hl" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
            <path d="M 0 1 L 10 5 L 0 9 z" fill="#a78bfa" />
          </marker>
        </defs>
        <g id="edges-g"></g>
      </svg>
      <div id="nodes-layer"></div>
    </div>

    <div class="canvas-hud">
      <span><i class="dot green"></i>Build+Learn 完成</span>
      <span><i class="dot amber"></i>Build 完成 / Learn 待还债</span>
      <span><i class="dot slate"></i>规划中</span>
      <span>· 空白处拖拽平移 · 滚轮缩放 · 节点可自由拖动</span>
    </div>
  </section>

  <div class="resizer" id="resizer-right" title="左右拖动调整详情栏宽度"></div>

  <aside class="drawer" id="drawer"></aside>
</div>

<!-- Built-in Original Conversation Context Replay Modal -->
<div class="modal-backdrop" id="modal-backdrop">
  <div class="modal">
    <div class="modal-head">
      <div>
        <strong id="modal-title" style="font-size:14px;"></strong>
        <div id="modal-sub" style="font-size:11px;color:var(--muted);"></div>
      </div>
      <input type="text" class="modal-search" id="modal-search" placeholder="搜索本对话关键词（如 WebSocket / OOM / Mac Mini）..." />
      <button class="btn" id="modal-close">关闭 (Esc)</button>
    </div>
    <div class="modal-body">
      <div class="turn-list" id="turn-list"></div>
      <div class="turn-detail" id="turn-detail"></div>
    </div>
  </div>
</div>

<script>
const DATA = {data_json};
const POS_STORAGE_KEY = "yhs_dev_map_positions_v2";
const LAYOUT_STORAGE_KEY = "yhs_dev_map_layout_v1";

function escHtml(s) {{
  return String(s || "").replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
}}

function renderInlineMd(text) {{
  let s = escHtml(text);
  // Inline code first (protect content inside backticks)
  const codes = [];
  s = s.replace(/`([^`]+)`/g, (_, c) => {{
    codes.push(`<code>${{c}}</code>`);
    return `\x00C${{codes.length - 1}}\x00`;
  }});
  // Links: conversation:// opens built-in transcript replay
  s = s.replace(/\[([^\]]+)\]\(conversation:\/\/([a-f0-9-]+)\)/g,
    (_, lbl, cid) => `<a href="javascript:void(0)" onclick="openTranscript('${{cid}}')">📖 ${{lbl}}</a>`);
  s = s.replace(/\[([^\]]+)\]\((https?:\/\/[^)]+|file:\/\/[^)]+)\)/g,
    (_, lbl, url) => `<a href="${{url}}" target="_blank" rel="noopener">${{lbl}}</a>`);
  // Bold & italic
  s = s.replace(/\*\*([^*]+)\*\*/g, "<strong>$1</strong>");
  s = s.replace(/(^|[^\w*])\*([^*\n]+)\*(?!\*)/g, "$1<em>$2</em>");
  s = s.replace(/\x00C(\d+)\x00/g, (_, i) => codes[Number(i)]);
  return s;
}}

function renderMarkdown(md) {{
  if (!md) return "";
  const src = String(md).replace(/\r\n/g, "\n");
  // Protect fenced code blocks
  const blocks = [];
  const withPlaceholders = src.replace(/```([a-zA-Z0-9_-]*)\n([\s\S]*?)```/g, (_, lang, code) => {{
    blocks.push(`<pre class="md-code"><code>${{escHtml(code.replace(/\n$/, ""))}}</code></pre>`);
    return `\n\x00B${{blocks.length - 1}}\x00\n`;
  }});

  const lines = withPlaceholders.split("\n");
  const out = [];
  let i = 0;

  while (i < lines.length) {{
    const line = lines[i];
    const trim = line.trim();

    if (!trim) {{ i++; continue; }}
    const bm = trim.match(/^\x00B(\d+)\x00$/);
    if (bm) {{ out.push(blocks[Number(bm[1])]); i++; continue; }}
    if (/^---+$/.test(trim)) {{ out.push("<hr />"); i++; continue; }}

    // Headings
    const hm = trim.match(/^(#{{1,4}})\s+(.+)$/);
    if (hm) {{
      const lvl = hm[1].length;
      out.push(`<h${{lvl}}>${{renderInlineMd(hm[2])}}</h${{lvl}}>`);
      i++; continue;
    }}

    // Blockquote
    if (trim.startsWith(">")) {{
      const qLines = [];
      while (i < lines.length && lines[i].trim().startsWith(">")) {{
        qLines.push(lines[i].trim().replace(/^>\s?/, ""));
        i++;
      }}
      out.push(`<blockquote>${{qLines.map(renderInlineMd).join("<br/>")}}</blockquote>`);
      continue;
    }}

    // Markdown Table
    if (trim.includes("|") && i + 1 < lines.length && /^\s*\|?\s*[:\-]+\s*\|/.test(lines[i + 1])) {{
      const splitRow = (r) => r.trim().replace(/^\|/, "").replace(/\|$/, "").split("|").map(c => c.trim());
      const headers = splitRow(line);
      i += 2;
      const rows = [];
      while (i < lines.length && lines[i].trim().includes("|") && lines[i].trim() !== "") {{
        rows.push(splitRow(lines[i]));
        i++;
      }}
      out.push(`<table><thead><tr>${{headers.map(h => `<th>${{renderInlineMd(h)}}</th>`).join("")}}</tr></thead><tbody>${{rows.map(r => `<tr>${{r.map(c => `<td>${{renderInlineMd(c)}}</td>`).join("")}}</tr>`).join("")}}</tbody></table>`);
      continue;
    }}

    // Unordered list
    if (/^\s*[-*]\s+/.test(line)) {{
      const items = [];
      while (i < lines.length && /^\s*[-*]\s+/.test(lines[i])) {{
        items.push(`<li>${{renderInlineMd(lines[i].replace(/^\s*[-*]\s+/, ""))}}</li>`);
        i++;
      }}
      out.push(`<ul>${{items.join("")}}</ul>`);
      continue;
    }}

    // Ordered list
    if (/^\s*\d+\.\s+/.test(line)) {{
      const items = [];
      while (i < lines.length && /^\s*\d+\.\s+/.test(lines[i])) {{
        items.push(`<li>${{renderInlineMd(lines[i].replace(/^\s*\d+\.\s+/, ""))}}</li>`);
        i++;
      }}
      out.push(`<ol>${{items.join("")}}</ol>`);
      continue;
    }}

    // Paragraph
    const pLines = [];
    while (i < lines.length && lines[i].trim() !== "" && !/^(#{{1,4}}\s|---+$|>|\s*[-*]\s+|\s*\d+\.\s+|\x00B\d+\x00$)/.test(lines[i].trim())) {{
      pLines.push(lines[i]);
      i++;
    }}
    out.push(`<p>${{pLines.map(renderInlineMd).join("<br/>")}}</p>`);
  }}
  return out.join("");
}}

const allNodes = [
  {{
    id: "nightwatch", phase: "Source", name: "夜航社 2x WS + REST",
    host: "Cloud API", build_done: true, learn_done: true, version: "live",
    x: 60, y: 120, code_stats: {{ file_count: 0, total_lines: 0, files: [] }},
    detail_md: "外部唯一实时行情与期权流数据源：\n- flow_url: 期权大单成交流\n- url: index-price / stock-trades / option-quotes\n- REST: 60 RPM / 5 并发 / 100k 月配额",
    conversations: [{{ label: "00. MCP API Key Strategy Discussion", id: "90c39a59-5f17-4daf-9843-953e4cdeb8aa" }}],
    self_check: []
  }},
  ...DATA.modules
];

// Load saved node positions
const savedPos = JSON.parse(localStorage.getItem(POS_STORAGE_KEY) || "{{}}");
allNodes.forEach(n => {{
  if (savedPos[n.id]) {{ n.x = savedPos[n.id].x; n.y = savedPos[n.id].y; }}
}});

let panX = 24, panY = 50, scale = 0.78;
let selectedNodeId = "collector";
let activeCardId = null;
let timelineActiveModules = null;

function statusDot(m) {{
  if (m.id === "nightwatch") return "cyan";
  if (m.build_done && m.learn_done) return "green";
  if (m.build_done && !m.learn_done) return "amber";
  return "slate";
}}

function applyTransform() {{
  document.getElementById("viewport").style.transform = `translate(${{panX}}px, ${{panY}}px) scale(${{scale}})`;
}}

function fitView() {{
  const stage = document.getElementById("stage").getBoundingClientRect();
  const minX = Math.min(...allNodes.map(n => n.x)) - 40;
  const maxX = Math.max(...allNodes.map(n => n.x + 240)) + 40;
  const minY = Math.min(...allNodes.map(n => n.y)) - 60;
  const maxY = Math.max(...allNodes.map(n => n.y + 150)) + 60;
  const sx = stage.width / (maxX - minX);
  const sy = stage.height / (maxY - minY);
  scale = Math.max(0.42, Math.min(1.05, Math.min(sx, sy)));
  panX = (stage.width - (maxX - minX) * scale) / 2 - minX * scale;
  panY = (stage.height - (maxY - minY) * scale) / 2 - minY * scale;
  applyTransform();
}}

function renderKpiSummary() {{
  const built = DATA.modules.filter(m => m.build_done).length;
  const learned = DATA.modules.filter(m => m.learn_done).length;
  const lines = DATA.modules.reduce((a, m) => a + (m.code_stats?.total_lines || 0), 0);
  const convCount = Object.keys(DATA.transcripts || {{}}).length;
  document.getElementById("kpi-summary").textContent =
    `Build ${{built}}/${{DATA.modules.length}} · Learn ${{learned}}/${{DATA.modules.length}} · ${{lines}} 行代码 · ${{DATA.commits.length}} 次提交 · 已内置 ${{convCount}} 条原对话回放`;
}}

function renderGroups() {{
  document.getElementById("groups-layer").innerHTML = DATA.groups.map(g => `
    <div class="group-box" style="left:${{g.x}}px;top:${{g.y}}px;width:${{g.w}}px;height:${{g.h}}px;background:${{g.color}};border-color:${{g.border}};">
      <span class="group-label">${{g.label}}</span>
    </div>
  `).join("");
}}

function getHighlightSet() {{
  if (timelineActiveModules) return new Set(timelineActiveModules);
  if (activeCardId) {{
    const card = [...DATA.knowledge, ...DATA.decisions].find(c => c.id === activeCardId);
    return new Set(card ? card.modules : []);
  }}
  return new Set();
}}

function renderEdges() {{
  const g = document.getElementById("edges-g");
  const hlSet = getHighlightSet();
  const nodeMap = Object.fromEntries(allNodes.map(n => [n.id, n]));
  let html = "";

  DATA.edges.forEach(e => {{
    const a = nodeMap[e.from], b = nodeMap[e.to];
    if (!a || !b) return;
    const x1 = a.x + 220, y1 = a.y + 58;
    const x2 = b.x, y2 = b.y + 58;
    const dx = Math.max(60, Math.abs(x2 - x1) * 0.45);
    const d = `M ${{x1}} ${{y1}} C ${{x1 + dx}} ${{y1}}, ${{x2 - dx}} ${{y2}}, ${{x2}} ${{y2}}`;
    const isLive = a.build_done && b.build_done;
    const isHl = hlSet.size > 0 && (hlSet.has(e.from) && hlSet.has(e.to));
    const isDim = hlSet.size > 0 && !isHl;
    const cls = `edge-path ${{isLive ? "live" : ""}} ${{isHl ? "highlighted" : ""}} ${{isDim ? "dimmed" : ""}}`;
    const marker = isHl ? "url(#arrow-hl)" : (isLive ? "url(#arrow-live)" : "url(#arrow)");
    const mx = (x1 + x2) / 2, my = (y1 + y2) / 2;
    const lw = e.label.length * 7 + 16;

    html += `<path class="${{cls}}" d="${{d}}" marker-end="${{marker}}" />`;
    html += `<g style="opacity:${{isDim ? 0.2 : 0.95}}">
      <rect class="edge-label-bg" x="${{mx - lw/2}}" y="${{my - 10}}" width="${{lw}}" height="20" />
      <text class="edge-label-txt" x="${{mx}}" y="${{my}}">${{e.label}}</text>
    </g>`;
  }});
  g.innerHTML = html;
}}

function renderNodes() {{
  const container = document.getElementById("nodes-layer");
  const hlSet = getHighlightSet();
  container.innerHTML = allNodes.map(n => {{
    const isHl = hlSet.has(n.id);
    const isDim = hlSet.size > 0 && !isHl;
    const sel = selectedNodeId === n.id ? "selected" : "";
    const cls = `node ${{sel}} ${{isHl ? "highlighted" : ""}} ${{isDim ? "dimmed" : ""}}`;
    const bBadge = n.id === "nightwatch"
      ? `<span class="badge ok">API Live</span>`
      : `<span class="badge ${{n.build_done ? "ok" : ""}}">Build ${{n.build_done ? "✓" : "○"}}</span>
         <span class="badge ${{n.learn_done ? "ok" : (n.build_done ? "debt" : "")}}">Learn ${{n.learn_done ? "✓" : "○"}}</span>`;
    const loc = n.code_stats.file_count > 0 ? `<span class="badge">${{n.code_stats.file_count}}py · ${{n.code_stats.total_lines}}L</span>` : "";
    return `
      <div class="${{cls}}" data-id="${{n.id}}" style="left:${{n.x}}px;top:${{n.y}}px;">
        ${{n.id !== "nightwatch" ? '<span class="port in"></span>' : ''}}
        ${{n.id !== "web" ? '<span class="port out"></span>' : ''}}
        <div class="node-head">
          <span class="node-id"><i class="dot ${{statusDot(n)}}"></i>${{n.id}}</span>
          <span class="badge host">${{n.host}}</span>
        </div>
        <div class="node-name">${{n.name}}</div>
        <div class="badges">${{bBadge}}${{loc}}</div>
      </div>
    `;
  }}).join("");

  container.querySelectorAll(".node").forEach(el => {{
    let dragging = false, moved = false, sx = 0, sy = 0, ox = 0, oy = 0;
    const node = allNodes.find(n => n.id === el.dataset.id);

    el.addEventListener("mousedown", (ev) => {{
      ev.stopPropagation();
      dragging = true; moved = false;
      sx = ev.clientX; sy = ev.clientY; ox = node.x; oy = node.y;
      const onMove = (me) => {{
        if (!dragging) return;
        const dx = (me.clientX - sx) / scale;
        const dy = (me.clientY - sy) / scale;
        if (Math.abs(dx) > 3 || Math.abs(dy) > 3) moved = true;
        node.x = Math.round(ox + dx);
        node.y = Math.round(oy + dy);
        el.style.left = node.x + "px";
        el.style.top = node.y + "px";
        renderEdges();
      }};
      const onUp = () => {{
        dragging = false;
        window.removeEventListener("mousemove", onMove);
        window.removeEventListener("mouseup", onUp);
        if (moved) {{
          const store = JSON.parse(localStorage.getItem(POS_STORAGE_KEY) || "{{}}");
          store[node.id] = {{ x: node.x, y: node.y }};
          localStorage.setItem(POS_STORAGE_KEY, JSON.stringify(store));
        }} else {{
          selectedNodeId = node.id;
          activeCardId = null;
          renderNodes(); renderEdges(); renderCards(); renderNodeDrawer(node);
        }}
      }};
      window.addEventListener("mousemove", onMove);
      window.addEventListener("mouseup", onUp);
    }});
  }});
}}

function renderCards() {{
  const cards = [...DATA.knowledge, ...DATA.decisions];
  const list = document.getElementById("cards-list");
  list.innerHTML = cards.map(c => `
    <div class="kcard ${{activeCardId === c.id ? "active" : ""}}" data-card="${{c.id}}">
      <div class="tag">${{c.kind === "decision" ? "实践踩坑 ADR" : "思维/架构卡"}} · ${{c.id}}</div>
      <div class="title">${{c.title}}</div>
      <div class="badges">${{(c.modules || []).map(m => `<span class="badge">${{m}}</span>`).join("")}}</div>
    </div>
  `).join("");
  list.querySelectorAll(".kcard").forEach(el => {{
    el.addEventListener("click", () => {{
      activeCardId = el.dataset.card;
      selectedNodeId = null;
      timelineActiveModules = null;
      renderNodes(); renderEdges(); renderCards();
      renderCardDrawer(cards.find(c => c.id === activeCardId));
    }});
  }});
}}

function convButtonsHtml(convs, defaultQuery = "") {{
  if (!convs || !convs.length) return "<p style='color:var(--muted);font-size:12px;'>暂无关联对话</p>";
  return convs.map(c => {{
    const id = typeof c === "string" ? c : c.id;
    const tr = DATA.transcripts[id];
    const label = typeof c === "string" ? (tr ? tr.label : `对话 ${{id.slice(0,8)}}`) : c.label;
    const countTxt = tr ? `${{tr.turn_count}} 轮对话` : "未找到本机记录";
    return `
      <div class="link-row clickable" onclick="openTranscript('${{id}}', '${{defaultQuery.replace(/'/g, "")}}')">
        <div>
          <strong style="color:var(--cyan);">📖 ${{label}}</strong>
          <div style="font-size:10.5px;color:var(--muted);">${{countTxt}} · 点击直接查看原对话上下文</div>
        </div>
        <span class="badge host">打开回放</span>
      </div>
    `;
  }}).join("");
}}

function renderNodeDrawer(node) {{
  if (!node) return;
  const relatedCards = [...DATA.knowledge, ...DATA.decisions].filter(c => (c.modules || []).includes(node.id));
  const relatedCommits = DATA.commits.filter(cm => (cm.touched_modules || []).includes(node.id) || cm.trailers["YHS-Module"] === node.id);
  const filesHtml = (node.code_stats.files || []).map(f => `<span class="file-pill">${{f.path}} (${{f.lines}}L)</span>`).join("") || "<span style='color:var(--muted);font-size:12px;'>尚未创建代码文件</span>";
  const checksHtml = (node.self_check || []).map((item, i) => {{
    const q = typeof item === "string" ? item : item.q;
    const a = typeof item === "string" ? "" : (item.a || "");
    const key = `yhs_chk_${{node.id}}_${{i}}`;
    const checked = localStorage.getItem(key) === "1" ? "checked" : "";
    return `
      <div class="check-card">
        <div class="check-top">
          <label>
            <input type="checkbox" ${{checked}} onchange="localStorage.setItem('${{key}}', this.checked ? '1' : '0')" />
            <span>${{i+1}}. ${{q}}</span>
          </label>
          ${{a ? `<button class="ans-toggle" onclick="toggleAns(this)">参考答案</button>` : ""}}
        </div>
        ${{a ? `<div class="ans-box md-body"><strong>参考答案：</strong>${{renderInlineMd(a)}}</div>` : ""}}
      </div>
    `;
  }}).join("");

  const gitChainHtml = relatedCommits.length
    ? `<div class="git-chain">${{relatedCommits.slice().reverse().map((cm, idx) => {{
        const isHead = idx === 0;
        const trailers = Object.entries(cm.trailers || {{}}).map(([k, v]) => `<div style="color:var(--purple);margin-top:3px;"><strong>${{k}}:</strong> ${{v}}</div>`).join("");
        const files = (cm.files || []).map(f => `<span class="file-pill">${{f}}</span>`).join("");
        return `
          <div class="git-node ${{isHead ? "head" : ""}}" onclick="this.classList.toggle('expanded')">
            <div class="git-node-head">
              <span><span class="git-hash">${{cm.hash}}</span> ${{isHead ? '<span class="badge ok">HEAD</span>' : ''}}</span>
              <span style="color:var(--muted)">${{cm.date}} · 点开看文件</span>
            </div>
            <div class="git-msg">${{cm.subject}}</div>
            <div class="git-extra">
              <div>${{files}}</div>
              ${{trailers}}
            </div>
          </div>
        `;
      }}).join("")}}</div>`
    : "<p style='color:var(--muted);font-size:12px;'>暂无提交记录</p>";

  document.getElementById("drawer").innerHTML = `
    <h2><i class="dot ${{statusDot(node)}}"></i> ${{node.id}} — ${{node.name}}</h2>
    <div class="badges" style="margin-bottom:8px;">
      <span class="badge host">${{node.host}}</span>
      <span class="badge">${{node.phase}}</span>
      <span class="badge">${{node.version}}</span>
    </div>
    <div class="section-title">原对话上下文回放（点击直接展开）</div>
    ${{convButtonsHtml(node.conversations)}}
    ${{checksHtml ? `<div class="section-title">实践自检题（先思考 → 点参考答案核对）</div>${{checksHtml}}` : ""}}
    <div class="section-title">Git 演进链 (${{relatedCommits.length}} 个节点，由新到旧)</div>
    ${{gitChainHtml}}
    <div class="section-title">关联思维卡 &amp; 踩坑 ADR (${{relatedCards.length}})</div>
    ${{relatedCards.map(c => `<div class="link-row clickable" onclick="openCard('${{c.id}}')"><span>${{c.title}}</span><span class="badge">高亮</span></div>`).join("") || "<p style='color:var(--muted);font-size:12px;'>暂无</p>"}}
    <div class="section-title">代码现状</div>
    <div>${{filesHtml}}</div>
    <div class="section-title">模块说明与 30 秒原理</div>
    <div class="md-box md-body">${{renderMarkdown(node.detail_md || "暂无详细说明")}}</div>
  `;
}}

function renderCardDrawer(card) {{
  if (!card) return;
  document.getElementById("drawer").innerHTML = `
    <h2>${{card.title}}</h2>
    <div class="badges" style="margin-bottom:8px;">
      <span class="badge">${{card.kind === "decision" ? "实践踩坑 ADR" : "思维/架构卡"}}</span>
      <span class="badge">${{card.file}}</span>
    </div>
    <div class="section-title">来源对话回放（点击直接读原话）</div>
    ${{convButtonsHtml(card.conversations)}}
    <div class="section-title">受影响模块（画布已高亮连线）</div>
    <div class="badges">${{(card.modules || []).map(m => `<span class="badge host">${{m}}</span>`).join("")}}</div>
    <div class="section-title">凝练正文</div>
    <div class="md-box md-body">${{renderMarkdown(card.body)}}</div>
  `;
}}

window.toggleAns = function(btn) {{
  const box = btn.closest(".check-card").querySelector(".ans-box");
  const isOpen = box.classList.toggle("open");
  btn.textContent = isOpen ? "收起答案" : "参考答案";
}};

window.openCard = function(id) {{
  const cards = [...DATA.knowledge, ...DATA.decisions];
  activeCardId = id; selectedNodeId = null; timelineActiveModules = null;
  renderNodes(); renderEdges(); renderCards();
  renderCardDrawer(cards.find(c => c.id === id));
}};

// Transcript Replay Modal
let currentTranscript = null;
let currentTurnIdx = 0;

window.openTranscript = function(convId, initialQuery = "") {{
  const tr = DATA.transcripts[convId];
  if (!tr) {{
    alert("未在本机找到该对话的 transcript.jsonl 记录：" + convId);
    return;
  }}
  currentTranscript = tr;
  currentTurnIdx = 0;
  document.getElementById("modal-title").textContent = tr.label;
  document.getElementById("modal-sub").textContent = `Conversation ID: ${{tr.id}} · 共 ${{tr.turn_count}} 轮（已自动脱敏 API Key）`;
  const searchEl = document.getElementById("modal-search");
  searchEl.value = initialQuery;
  renderTranscriptModal(initialQuery);
  document.getElementById("modal-backdrop").classList.add("open");
}};

function renderTranscriptModal(filter = "") {{
  if (!currentTranscript) return;
  const q = filter.trim().toLowerCase();
  const turns = currentTranscript.turns.filter(t => !q || t.user.toLowerCase().includes(q) || t.assistant.toLowerCase().includes(q));
  const listEl = document.getElementById("turn-list");
  if (!turns.length) {{
    listEl.innerHTML = "<p style='color:var(--muted);font-size:12px;padding:8px;'>没有匹配该关键词的轮次</p>";
    document.getElementById("turn-detail").innerHTML = "";
    return;
  }}
  if (currentTurnIdx >= turns.length) currentTurnIdx = 0;
  listEl.innerHTML = turns.map((t, idx) => `
    <button class="turn-nav ${{idx === currentTurnIdx ? "active" : ""}}" onclick="selectTurn(${{idx}})">
      <div class="meta">第 ${{t.turn}} 轮 · ${{t.time}}</div>
      <div>${{t.user.slice(0, 62).replace(/</g, "&lt;")}}${{t.user.length > 62 ? "…" : ""}}</div>
    </button>
  `).join("");

  const cur = turns[currentTurnIdx];
  document.getElementById("turn-detail").innerHTML = `
    <div class="bubble user">
      <div class="bubble-label">你当时的原始提问（第 ${{cur.turn}} 轮 · ${{cur.time}}）</div>
      <div class="md-body">${{renderMarkdown(cur.user)}}</div>
    </div>
    <div class="bubble ai">
      <div class="bubble-label">Neon 当时的核心回复</div>
      <div class="md-body">${{renderMarkdown(cur.assistant || "（该轮仅执行工具调用）")}}</div>
    </div>
  `;
}}

window.selectTurn = function(idx) {{
  currentTurnIdx = idx;
  renderTranscriptModal(document.getElementById("modal-search").value);
}};

document.getElementById("modal-search").addEventListener("input", (e) => {{
  currentTurnIdx = 0;
  renderTranscriptModal(e.target.value);
}});
document.getElementById("modal-close").addEventListener("click", () => {{
  document.getElementById("modal-backdrop").classList.remove("open");
}});
document.getElementById("modal-backdrop").addEventListener("click", (e) => {{
  if (e.target.id === "modal-backdrop") document.getElementById("modal-backdrop").classList.remove("open");
}});
window.addEventListener("keydown", (e) => {{
  if (e.key === "Escape") document.getElementById("modal-backdrop").classList.remove("open");
}});

// Pan & Zoom on Stage
const stage = document.getElementById("stage");
let isPanning = false, pStartX = 0, pStartY = 0;
stage.addEventListener("mousedown", (e) => {{
  if (e.target.closest(".node") || e.target.closest(".timeline-bar") || e.target.closest(".canvas-hud")) return;
  isPanning = true; stage.classList.add("panning");
  pStartX = e.clientX - panX; pStartY = e.clientY - panY;
}});
window.addEventListener("mousemove", (e) => {{
  if (!isPanning) return;
  panX = e.clientX - pStartX; panY = e.clientY - pStartY;
  applyTransform();
}});
window.addEventListener("mouseup", () => {{ isPanning = false; stage.classList.remove("panning"); }});
stage.addEventListener("wheel", (e) => {{
  e.preventDefault();
  const factor = e.deltaY < 0 ? 1.08 : 0.92;
  const nextScale = Math.max(0.35, Math.min(1.6, scale * factor));
  const rect = stage.getBoundingClientRect();
  const mx = e.clientX - rect.left, my = e.clientY - rect.top;
  panX = mx - (mx - panX) * (nextScale / scale);
  panY = my - (my - panY) * (nextScale / scale);
  scale = nextScale;
  applyTransform();
}}, {{ passive: false }});

document.getElementById("btn-fit").addEventListener("click", fitView);
document.getElementById("btn-zoom-in").addEventListener("click", () => {{ scale = Math.min(1.6, scale * 1.15); applyTransform(); }});
document.getElementById("btn-zoom-out").addEventListener("click", () => {{ scale = Math.max(0.35, scale * 0.85); applyTransform(); }});
document.getElementById("btn-reset-pos").addEventListener("click", () => {{
  localStorage.removeItem(POS_STORAGE_KEY);
  location.reload();
}});
document.getElementById("btn-clear-hl").addEventListener("click", () => {{
  activeCardId = null; timelineActiveModules = null;
  renderNodes(); renderEdges(); renderCards();
}});

// Timeline overlay
const tlBar = document.getElementById("timeline-bar");
const tlSlider = document.getElementById("tl-slider");
function showCommit(idx) {{
  const c = DATA.commits[idx];
  if (!c) return;
  document.getElementById("tl-meta").textContent = `[${{idx+1}}/${{DATA.commits.length}}] ${{c.date}} · ${{c.hash}} — ${{c.subject}}`;
  timelineActiveModules = c.touched_modules.length ? c.touched_modules : ["collector"];
  activeCardId = null;
  renderNodes(); renderEdges(); renderCards();
}}
document.getElementById("btn-timeline").addEventListener("click", () => {{
  tlBar.classList.toggle("open");
  if (tlBar.classList.contains("open") && DATA.commits.length) {{
    tlSlider.max = DATA.commits.length - 1;
    tlSlider.value = DATA.commits.length - 1;
    showCommit(DATA.commits.length - 1);
  }} else {{
    timelineActiveModules = null;
    renderNodes(); renderEdges();
  }}
}});
tlSlider.addEventListener("input", () => showCommit(Number(tlSlider.value)));
document.getElementById("tl-close").addEventListener("click", () => {{
  tlBar.classList.remove("open");
  timelineActiveModules = null;
  renderNodes(); renderEdges();
}});

// Resizable Left & Right Sidebars
(function initResizers() {{
  const leftRail = document.getElementById("left-rail");
  const rightDrawer = document.getElementById("drawer");
  const resLeft = document.getElementById("resizer-left");
  const resRight = document.getElementById("resizer-right");

  const saved = JSON.parse(localStorage.getItem(LAYOUT_STORAGE_KEY) || "{{}}");
  if (saved.left) leftRail.style.width = saved.left + "px";
  if (saved.right) rightDrawer.style.width = saved.right + "px";

  function bindResizer(handle, side) {{
    handle.addEventListener("mousedown", (e) => {{
      e.preventDefault();
      handle.classList.add("dragging");
      document.body.style.cursor = "col-resize";
      document.body.style.userSelect = "none";
      const startX = e.clientX;
      const startW = (side === "left" ? leftRail : rightDrawer).getBoundingClientRect().width;

      const onMove = (me) => {{
        const delta = me.clientX - startX;
        const nextW = side === "left"
          ? Math.max(170, Math.min(520, Math.round(startW + delta)))
          : Math.max(260, Math.min(760, Math.round(startW - delta)));
        (side === "left" ? leftRail : rightDrawer).style.width = nextW + "px";
      }};
      const onUp = () => {{
        handle.classList.remove("dragging");
        document.body.style.cursor = "";
        document.body.style.userSelect = "";
        window.removeEventListener("mousemove", onMove);
        window.removeEventListener("mouseup", onUp);
        const cur = JSON.parse(localStorage.getItem(LAYOUT_STORAGE_KEY) || "{{}}");
        cur[side] = Math.round((side === "left" ? leftRail : rightDrawer).getBoundingClientRect().width);
        localStorage.setItem(LAYOUT_STORAGE_KEY, JSON.stringify(cur));
      }};
      window.addEventListener("mousemove", onMove);
      window.addEventListener("mouseup", onUp);
    }});
  }}
  bindResizer(resLeft, "left");
  bindResizer(resRight, "right");
}})();

// Boot
renderKpiSummary();
renderGroups();
renderNodes();
renderEdges();
renderCards();
renderNodeDrawer(allNodes.find(n => n.id === selectedNodeId));
setTimeout(fitView, 30);
</script>
</body>
</html>
"""


def main() -> int:
    modules = _parse_roadmap()
    knowledge = _load_cards(KNOWLEDGE_DIR, "knowledge")
    decisions = _load_cards(DECISIONS_DIR, "decision")
    commits = _load_git_history()
    transcripts = _collect_transcripts(modules, knowledge, decisions, commits)

    payload = {
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "modules": modules,
        "knowledge": knowledge,
        "decisions": decisions,
        "commits": commits,
        "edges": DATA_EDGES,
        "groups": HOST_GROUPS,
        "transcripts": transcripts,
    }
    DEFAULT_OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    DEFAULT_OUTPUT.write_text(_build_html(payload), encoding="utf-8")
    print(
        f"Generated {DEFAULT_OUTPUT.relative_to(REPO_ROOT).as_posix()} "
        f"({len(modules)} modules, {len(knowledge)} knowledge cards, "
        f"{len(decisions)} ADRs, {len(commits)} commits, {len(transcripts)} embedded transcripts)"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
