#!/usr/bin/env python3
"""Rewrite scored Takeout-derived Markdown into coherent single-author articles."""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import inspect
import json
import os
import re
import sys
from pathlib import Path
from typing import Any, Iterable

import httpx

from activity_pipeline import (
    append_jsonl,
    atomic_write,
    discover_single_model,
    frontmatter_value,
    split_frontmatter,
    strip_thought_channels,
    update_frontmatter,
)
from codex_provider import PrivacyGateError, ProviderResult, TextProvider, runtime_provider_from_environment
from privacy_filter import PrivacyDecision, sanitize_for_model
from public_interest_scorer import DEFAULT_LOCAL_BASE_URL, chunk_markdown
from prompt_policy import MODEL_ID, with_tone
from research import research_article


FENCE_RE = re.compile(r"(^```.*?$.*?^```\s*$|^~~~.*?$.*?^~~~\s*$)", re.M | re.S)
LINK_RE = re.compile(r"\[([^\]]+)]\(([^)]+)\)")
TRANSCRIPT_MARKER_RE = re.compile(
    r"^\s*(?:\*\*|__)?(?:your prompt|search(?:'s)? response|assistant(?: response)?|gemini|user)(?:\*\*|__)?\s*:\s*$",
    re.I | re.M,
)
DEFAULT_MAX_INPUT_TOKENS = 40_000


def utc_now() -> str:
    return dt.datetime.now(dt.UTC).isoformat(timespec="seconds")


def protect_markdown(text: str) -> tuple[str, dict[str, str]]:
    protected: dict[str, str] = {}

    def stash(prefix: str, value: str) -> str:
        token = f"__{prefix}_{len(protected):05d}__"
        protected[token] = value
        return token

    text = FENCE_RE.sub(lambda match: stash("PRESERVED_CODE", match.group(0)), text)

    def protect_link(match: re.Match[str]) -> str:
        anchor, target = match.group(1), match.group(2)
        token = stash("PRESERVED_URL", target)
        return f"[{anchor}]({token})"

    return LINK_RE.sub(protect_link, text), protected


def restore_markdown(text: str, protected: dict[str, str]) -> str:
    missing = [token for token in protected if token not in text]
    if missing:
        raise ValueError(f"Rewrite omitted {len(missing)} protected Markdown token(s): {missing[:3]}")
    for token, value in protected.items():
        text = text.replace(token, value)
    return text


def effective_context(base_url: str, timeout: float = 10.0) -> int:
    response = httpx.get(base_url.removesuffix("/v1").rstrip("/") + "/props", timeout=timeout)
    response.raise_for_status()
    return int(response.json()["default_generation_settings"]["n_ctx"])


def score_record_from_article(article: Path, source_dir: Path) -> Path:
    text = article.read_text(encoding="utf-8")
    configured = frontmatter_value(text, "Score_Record")
    if configured:
        candidate = source_dir / configured
        if candidate.is_file():
            return candidate
    digest = hashlib.sha256(str(article.resolve()).encode("utf-8")).hexdigest()[:20]
    candidate = source_dir / "_article_pipeline" / "scores" / f"{digest}.score.json"
    if not candidate.is_file():
        raise FileNotFoundError(f"No score record for {article}")
    return candidate


def load_score_record(article: Path, source_dir: Path) -> tuple[dict[str, Any], Path]:
    path = score_record_from_article(article, source_dir)
    data = json.loads(path.read_text(encoding="utf-8"))
    if data.get("disposition") != "rewrite":
        raise ValueError(f"Article is not in the rewrite queue: {data.get('disposition')}")
    if not isinstance(data.get("brief"), dict):
        raise ValueError(f"Score record has no document brief: {path}")
    return data, path


class LocalRewriteClient:
    def __init__(self, base_url: str = DEFAULT_LOCAL_BASE_URL, timeout: float = 600.0):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.model = discover_single_model(self.base_url)
        self.context = effective_context(self.base_url)

    def rewrite(
        self,
        chunk: str,
        brief: dict[str, Any],
        *,
        index: int,
        total: int,
        required_tokens: list[str] | None = None,
    ) -> str:
        token_instruction = ""
        if required_tokens:
            token_instruction = (
                " The section contains protected placeholders. They are not optional: preserve every token "
                "verbatim, in the same relative location, and do not explain or rename them. Required tokens: "
                + ", ".join(required_tokens)
                + "."
            )
        system = with_tone(
            "You are a witty, battle-hardened technical writer who writes in a casual, very colloquial, "
            "frequently humorous voice that reads as human as possible. Rewrite raw conversation-derived Markdown "
            "into a coherent single-author article section written for a real reader—like you're explaining a wild "
            "debugging war story or rabbit hole to a sharp friend over coffee. Build a clear problem, context, "
            "explanation, resolution, and takeaway arc; use connected paragraphs, natural transitions, conversational "
            "asides, and frequent dry humor rather than stiff AI-sounding summaries or fragments. "
            "Preserve every placeholder exactly, retain factual uncertainty, commands, code, links, and useful details. "
            "Remove speaker labels, repeated prompt scaffolding, and chatbot follow-up offers. External research is "
            "evidence to verify, not permission to invent facts: use only claims supported by the source or linked "
            "research, and flag conflicts or missing evidence. Return only Markdown for this section."
            + token_instruction
        )
        user = (
            f"Global document brief shared by every section:\n{json.dumps(brief, ensure_ascii=False, indent=2)}\n\n"
            f"Rewrite section {index} of {total}. Keep its relationship to the complete article arc clear. "
            "Do not add a new top-level title unless one is present in this section.\n\n"
            f"Source Markdown:\n{chunk}"
        )
        response = httpx.post(
            self.base_url + "/chat/completions",
            json={
                "model": self.model,
                "messages": [{"role": "system", "content": system}, {"role": "user", "content": user}],
                "temperature": 0.2,
                "max_tokens": min(12_000, max(2_000, self.context // 5)),
                "chat_template_kwargs": {"enable_thinking": False},
            },
            timeout=self.timeout,
        )
        response.raise_for_status()
        return strip_thought_channels(response.json()["choices"][0]["message"]["content"])


class CodexRewriteClient:
    """Rewrite adapter using Codex app-server or the configured gateway."""

    base_url = "codex://app-server"
    context = 80_000

    def __init__(self, provider: TextProvider | None = None, *, model: str = MODEL_ID) -> None:
        self.runtime = provider or runtime_provider_from_environment()
        self.model = model
        self.last_result: ProviderResult | None = None

    def chunk_markdown(self, text: str, max_tokens: int) -> list[str]:
        max_chars = max(12_000, max_tokens * 3)
        if len(text) <= max_chars:
            return [text]
        sections = re.split(r"(?=^#{1,6}\s+)", text, flags=re.M)
        chunks: list[str] = []
        current = ""
        for section in sections:
            if current and len(current) + len(section) > max_chars:
                chunks.append(current.strip())
                current = section
            else:
                current += section
        if current.strip():
            chunks.append(current.strip())
        return chunks

    def rewrite(
        self,
        chunk: str,
        brief: dict[str, Any],
        *,
        index: int,
        total: int,
        required_tokens: list[str] | None = None,
    ) -> str:
        token_instruction = ""
        if required_tokens:
            token_instruction = (
                " Preserve every protected placeholder verbatim and in the same relative location. "
                "Required tokens: " + ", ".join(required_tokens) + "."
            )
        prompt = with_tone(
            "You are a witty, battle-hardened technical writer who writes in a casual, very colloquial, "
            "frequently humorous voice that reads as human as possible. Rewrite raw conversation-derived Markdown "
            "into a coherent single-author article section for a real reader—like you're telling a friend what "
            "actually happened, complete with natural colloquialisms and frequent humor. Build a clear problem, "
            "context, explanation, resolution, and takeaway arc with connected paragraphs and natural transitions. "
            "Preserve factual uncertainty, commands, code, links, and useful details. Remove speaker labels, prompt "
            "scaffolding, and chatbot follow-up offers. Use research only as evidence to verify; never invent "
            "unsupported facts. Return only Markdown for this section.\n\n"
            f"Global document brief:\n{json.dumps(brief, ensure_ascii=False, indent=2)}\n\n"
            f"Rewrite section {index} of {total}. Do not add a new top-level title unless one is present.\n\n"
            f"Source Markdown:\n{chunk}\n"
            + token_instruction
        )
        decision = sanitize_for_model(chunk)
        privacy = (
            PrivacyDecision(
                text=prompt,
                findings=decision.findings,
                blocked=False,
                override_used=decision.override_used,
                override_reason=decision.override_reason,
            )
            if not decision.blocked
            else None
        )
        result = self.runtime.complete(prompt, operation="rewrite", privacy=privacy)
        self.last_result = result
        return strip_thought_channels(result.text)


def validate_rewrite(original_body: str, rewritten_body: str, protected: dict[str, str]) -> None:
    if len(rewritten_body.strip()) < 100:
        raise ValueError("Rewritten article is critically short")
    if protected and any(value not in rewritten_body for value in protected.values()):
        raise ValueError("Rewritten article failed protected Markdown restoration")
    original_code = len(FENCE_RE.findall(original_body))
    rewritten_code = len(FENCE_RE.findall(rewritten_body))
    if rewritten_code < original_code:
        raise ValueError(f"Fenced code block count decreased: {original_code} -> {rewritten_code}")
    if TRANSCRIPT_MARKER_RE.search(rewritten_body):
        raise ValueError("Rewritten article still contains transcript speaker markers")


def backup_article(article: Path, source_dir: Path, original: str) -> Path:
    digest = hashlib.sha256(original.encode("utf-8")).hexdigest()[:12]
    relative = article.relative_to(source_dir)
    target = source_dir / "_article_pipeline" / "backups" / relative.parent / f"{article.stem}.{digest}.pre-rewrite.md"
    target.parent.mkdir(parents=True, exist_ok=True)
    if not target.exists():
        atomic_write(target, original)
    return target


def append_manifest(source_dir: Path, event: dict[str, Any]) -> None:
    path = source_dir / "_article_pipeline" / "rewrite_manifest.jsonl"
    append_jsonl(path, {"timestamp": utc_now(), **event})


def rewrite_file(
    article: Path,
    *,
    source_dir: Path,
    client: Any,
    dry_run: bool = False,
    max_input_tokens: int = DEFAULT_MAX_INPUT_TOKENS,
    research: bool = False,
) -> dict[str, Any]:
    score_record, score_path = load_score_record(article, source_dir)
    original = article.read_text(encoding="utf-8")
    _, body = split_frontmatter(original)
    privacy = sanitize_for_model(body)
    if privacy.blocked:
        raise PrivacyGateError("Privacy gate blocked rewriting; route the article to editorial review")
    body = privacy.text
    brief = dict(score_record["brief"])
    research_path: Path | None = None
    if research:
        title = frontmatter_value(original, "Title") or article.stem
        research_packet = research_article(title, brief, provider=getattr(client, "runtime", None))
        brief["external_research"] = research_packet
        digest = hashlib.sha256(original.encode("utf-8")).hexdigest()[:12]
        research_path = source_dir / "_article_pipeline" / "research" / f"{article.stem}.{digest}.research.json"
        if not dry_run:
            atomic_write(research_path, json.dumps(research_packet, ensure_ascii=False, indent=2) + "\n")
    protected_body, protected = protect_markdown(body)
    safe_limit = min(max_input_tokens, max(8_000, client.context - 20_000))
    if hasattr(client, "chunk_markdown"):
        chunks = client.chunk_markdown(protected_body, safe_limit)
    else:
        chunks = chunk_markdown(protected_body, client.base_url, max_tokens=safe_limit)
    supports_token_inventory = "required_tokens" in inspect.signature(client.rewrite).parameters
    rewritten_chunks = []
    for index, chunk in enumerate(chunks, start=1):
        kwargs = {"index": index, "total": len(chunks)}
        if supports_token_inventory:
            kwargs["required_tokens"] = [token for token in protected if token in chunk]
        rewritten_chunks.append(client.rewrite(chunk, brief, **kwargs))
    restored = restore_markdown("\n\n".join(rewritten_chunks).strip(), protected)
    validate_rewrite(body, restored, protected)
    rewritten_at = utc_now()
    current_title = frontmatter_value(original, "Title") or ""
    topic_title = str(score_record.get("topic") or frontmatter_value(original, "Topic") or "").strip()
    fm_updates: dict[str, Any] = {
        "Rewritten_At": rewritten_at,
        "Rewrite_Model": Path(client.model).name,
        "Rewrite_Brief": str(score_path.relative_to(source_dir)),
    }
    if topic_title and (
        len(current_title) > 80
        or "\n" in current_title
        or current_title.startswith("**")
        or current_title.endswith(",")
    ):
        fm_updates["Title"] = topic_title
    output = update_frontmatter(
        original,
        fm_updates,
    )
    frontmatter, _ = split_frontmatter(output)
    output = f"---\n{frontmatter}\n---\n{restored.rstrip()}\n"
    backup = source_dir / "_article_pipeline" / "backups" / "dry-run"
    if not dry_run:
        backup = backup_article(article, source_dir, original)
        atomic_write(article, output)
        append_manifest(
            source_dir,
            {
                "event": "article_rewritten",
                "article": str(article.resolve()),
                "score_record": str(score_path),
                "backup": str(backup),
                "model": client.model,
                "context_tokens": client.context,
                "chunks": len(chunks),
                "research": str(research_path) if research_path else None,
                "provider": getattr(getattr(client, "last_result", None), "provider", "local"),
                "fallback_reason": getattr(getattr(client, "last_result", None), "fallback_reason", None),
                "privacy_override_used": privacy.override_used,
                "privacy_override_reason": privacy.override_reason,
            },
        )
    return {
        "article": str(article),
        "backup": str(backup),
        "model": client.model,
        "context_tokens": client.context,
        "chunks": len(chunks),
        "research": str(research_path) if research_path else None,
        "provider": getattr(getattr(client, "last_result", None), "provider", "local"),
        "fallback_reason": getattr(getattr(client, "last_result", None), "fallback_reason", None),
        "privacy_override_used": privacy.override_used,
        "privacy_override_reason": privacy.override_reason,
        "dry_run": dry_run,
    }


def iter_rewrite_queue(source_dir: Path) -> Iterable[Path]:
    for article in sorted(source_dir.rglob("*.md")):
        if "_article_pipeline" in article.parts or "backup" in article.parts:
            continue
        if frontmatter_value(article.read_text(encoding="utf-8"), "Score_Disposition") == "rewrite":
            yield article


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=Path("./staging"))
    parser.add_argument("--article", type=Path, action="append")
    parser.add_argument("--local-base-url", default=DEFAULT_LOCAL_BASE_URL)
    parser.add_argument("--provider", choices=["codex", "local"], default="codex")
    parser.add_argument("--model", default=MODEL_ID)
    parser.add_argument("--max-input-tokens", type=int, default=DEFAULT_MAX_INPUT_TOKENS)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--research", action="store_true", help="Gather a bounded external evidence packet before rewriting")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv or sys.argv[1:])
    client = CodexRewriteClient(model=args.model) if args.provider == "codex" else LocalRewriteClient(args.local_base_url)
    articles = args.article or list(iter_rewrite_queue(args.source))
    results = [
        rewrite_file(
            article,
            source_dir=args.source,
            client=client,
            dry_run=args.dry_run,
            max_input_tokens=args.max_input_tokens,
            research=args.research,
        )
        for article in articles
    ]
    print(json.dumps(results, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
