"""Adapters for non-MyActivity Google Takeout AI exports.

Supports:
1. Gemini in Workspace (`Takeout/Gemini in Workspace/Conversation History/conversation_*.txt`)
2. NotebookLM (`Takeout/NotebookLM/<Notebook>/Sources/*.html` paired with `* metadata.json`)
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import TYPE_CHECKING, Any, Iterator

if TYPE_CHECKING:
    from activity_pipeline import ActivityRecord


ALLOWED_NOTEBOOKLM_CONTENT_TYPES = {
    "SOURCE_CONTENT_TYPE_GEMINI_CHAT",
    "SOURCE_CONTENT_TYPE_MARKDOWN",
}

NOTEBOOK_HEADER_LINE_RE = re.compile(
    r"^\s*(?:\*\*|__)?(?:Timestamp|User|Gemini|Assistant)(?:\*\*|__)?\s*:\s*(.*)$",
    re.I,
)


def _extract_workspace_turn_text(turn: dict[str, Any]) -> tuple[list[str], list[str]]:
    """Extract user prompt and system response strings from one Workspace conversation turn."""
    prose: list[str] = []
    attachments: list[str] = []

    user_turn = turn.get("user_turn")
    if isinstance(user_turn, dict):
        prompt = str(user_turn.get("prompt", "")).strip()
        if prompt:
            prose.append(f"Your prompt:\n{prompt}")

    system_turn = turn.get("system_turn")
    if isinstance(system_turn, dict):
        for img in system_turn.get("images") or []:
            if isinstance(img, str) and img.strip():
                stem = img.strip()
                if not Path(stem).suffix:
                    stem = f"{stem}.jpg"
                attachments.append(stem)

        sys_chunks: list[str] = []
        for entry in system_turn.get("text") or []:
            if not isinstance(entry, dict):
                continue
            data = entry.get("data")
            if isinstance(data, str) and data.strip():
                # Skip raw Drive workflow builder JSON blobs that have no article prose
                stripped = data.strip()
                if stripped.startswith("{") and "workflow_id" in stripped and "workflow_edit_diff" in stripped:
                    continue
                sys_chunks.append(stripped)
            cards = entry.get("cards")
            if isinstance(cards, list):
                for card in cards:
                    if isinstance(card, dict):
                        content = str(card.get("content", "")).strip()
                        if content:
                            sys_chunks.append(content)
        if sys_chunks:
            prose.append("Assistant response:\n" + "\n\n".join(sys_chunks))

    return prose, attachments


def discover_workspace_conversations(root: Path) -> list[Path]:
    """Return sorted Gemini in Workspace conversation_*.txt files under root."""
    if not root.exists():
        return []
    if root.is_file():
        return [root] if root.name.startswith("conversation_") and root.suffix == ".txt" else []
    return sorted(
        path
        for path in root.rglob("conversation_*.txt")
        if path.is_file() and "gemini in workspace" in " ".join(p.lower() for p in path.parts)
    )


def iter_workspace_records(root: Path) -> Iterator[ActivityRecord]:
    """Yield ActivityRecord instances from Gemini in Workspace Conversation History files."""
    from activity_pipeline import ActivityRecord, canonical_json, normalize_timestamp, sha256_bytes

    candidates = discover_workspace_conversations(root)

    for path in candidates:
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            continue
        if not isinstance(raw, dict):
            continue

        turns = raw.get("conversation_turns")
        if not isinstance(turns, list) or not turns:
            continue

        prose_sections: list[str] = []
        attachments: list[str] = []
        has_system_prose = False

        for turn in turns:
            if not isinstance(turn, dict):
                continue
            turn_prose, turn_attachments = _extract_workspace_turn_text(turn)
            if any(p.startswith("Assistant response:") for p in turn_prose):
                has_system_prose = True
            prose_sections.extend(turn_prose)
            attachments.extend(turn_attachments)

        if not has_system_prose:
            continue

        raw_time = str(raw.get("creation_time") or raw.get("last_modification_time") or "")
        if not raw_time:
            continue
        timestamp = normalize_timestamp(raw_time)
        title = str(raw.get("title", "")).strip() or path.stem
        markdown_body = "\n\n".join(prose_sections).strip()
        dedup_attachments = tuple(dict.fromkeys(attachments))

        normalized_payload = {
            "source_product": "gemini_workspace",
            "time": timestamp,
            "title": title,
            "markdown": markdown_body,
            "attachments": dedup_attachments,
        }
        record_id = sha256_bytes(canonical_json(normalized_payload))
        yield ActivityRecord(
            source_product="gemini_workspace",
            source_record_id=record_id,
            occurred_at=timestamp,
            title=title,
            products=("Gemini in Workspace",),
            activity_controls=(),
            markdown_body=markdown_body,
            attachments=dedup_attachments,
            subtitles=(),
            source_path=str(path),
            content_hash=sha256_bytes(markdown_body.encode("utf-8")),
        )


def strip_notebooklm_headers(markdown: str) -> str:
    """Clean NotebookLM export header lines (**Timestamp** :, **User** :, **Gemini** :)."""
    output: list[str] = []
    for line in markdown.splitlines():
        match = NOTEBOOK_HEADER_LINE_RE.match(line)
        if match:
            tag_lower = line.split(":", 1)[0].lower()
            remainder = match.group(1).strip()
            if "timestamp" in tag_lower:
                continue
            if "gemini" in tag_lower or "assistant" in tag_lower:
                if remainder:
                    output.append(remainder)
                continue
            if "user" in tag_lower:
                if remainder:
                    output.append(f"Your prompt: {remainder}")
                continue
        output.append(line)
    return "\n".join(output).strip()


def _sibling_html_for_metadata(meta_path: Path) -> Path | None:
    if not meta_path.name.endswith(" metadata.json"):
        return None
    stem = meta_path.name[: -len(" metadata.json")]
    candidate = meta_path.with_name(f"{stem}.html")
    return candidate if candidate.is_file() else None


def discover_notebooklm_sources(root: Path) -> list[Path]:
    """Return sorted NotebookLM '* metadata.json' files under root."""
    if not root.exists():
        return []
    if root.is_file():
        return [root] if root.name.endswith(" metadata.json") else []
    return sorted(
        path
        for path in root.rglob("* metadata.json")
        if path.is_file()
        and "notebooklm" in " ".join(p.lower() for p in path.parts)
        and "Sources" in path.parts
    )


def iter_notebooklm_records(root: Path) -> Iterator[ActivityRecord]:
    """Yield ActivityRecord instances from NotebookLM Sources with chat or markdown content."""
    from activity_pipeline import (
        ActivityRecord,
        canonical_json,
        deterministic_html_to_markdown,
        normalize_timestamp,
        sha256_bytes,
    )

    meta_files = discover_notebooklm_sources(root)

    for meta_path in meta_files:
        try:
            meta_raw = json.loads(meta_path.read_text(encoding="utf-8"))
        except Exception:
            continue
        if not isinstance(meta_raw, dict):
            continue

        inner_meta = meta_raw.get("metadata")
        if not isinstance(inner_meta, dict):
            continue

        content_type = str(inner_meta.get("originalSourceContentType", "")).strip()
        if content_type not in ALLOWED_NOTEBOOKLM_CONTENT_TYPES:
            continue

        html_path = _sibling_html_for_metadata(meta_path)
        if html_path is None:
            continue

        raw_html = html_path.read_text(encoding="utf-8", errors="replace")
        raw_md = deterministic_html_to_markdown(raw_html)
        cleaned_md = strip_notebooklm_headers(raw_md)
        if not cleaned_md:
            continue

        raw_time = str(
            inner_meta.get("sourceAddedTimestamp")
            or (inner_meta.get("revisionData") or {}).get("dateAdded")
            or ""
        )
        if not raw_time:
            continue
        timestamp = normalize_timestamp(raw_time)

        source_title = str(meta_raw.get("title", "")).strip() or html_path.stem
        notebook_dir = meta_path.parent.parent
        notebook_name = notebook_dir.name.strip()
        if notebook_name and notebook_name.lower() not in source_title.lower():
            title = f"{notebook_name}: {source_title}"
        else:
            title = source_title

        normalized_payload = {
            "source_product": "notebooklm",
            "time": timestamp,
            "title": title,
            "markdown": cleaned_md,
        }
        record_id = sha256_bytes(canonical_json(normalized_payload))
        yield ActivityRecord(
            source_product="notebooklm",
            source_record_id=record_id,
            occurred_at=timestamp,
            title=title,
            products=("NotebookLM",),
            activity_controls=(),
            markdown_body=cleaned_md,
            attachments=(),
            subtitles=(),
            source_path=str(html_path),
            content_hash=sha256_bytes(cleaned_md.encode("utf-8")),
        )
