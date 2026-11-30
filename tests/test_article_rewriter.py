from __future__ import annotations

import json
from pathlib import Path

import pytest

from activity_pipeline import frontmatter_value
from article_rewriter import protect_markdown, restore_markdown, rewrite_file


class EchoRewriteClient:
    base_url = "http://local/v1"
    model = "/models/gemma-4-26B-A4B-it-QAT-Q4_0.gguf"
    context = 65_792

    def rewrite(self, chunk: str, brief: dict, *, index: int, total: int) -> str:
        assert brief["resolution"] == "Use the import-error command"
        return chunk.replace("Your prompt:\n", "").replace("Search's response:\n", "")


def create_scored_article(root: Path) -> Path:
    article = root / "article.md"
    body = """Your prompt:
Why does the DAG fail?

Search's response:
Run the diagnostic command, inspect the import traceback, and fix the invalid Python import before changing scheduling behavior.

```bash
airflow dags list-import-errors
```

Read the [Airflow documentation](https://airflow.apache.org/docs/apache-airflow/stable/) and preserve uncertainty about environment-specific paths.
"""
    article.write_text(
        "---\nTitle: Airflow import debugging\nDate: 2026-07-15_17_30\nTags:\n  - Airflow\n"
        "Score_Disposition: rewrite\nScore_Record: \"_article_pipeline/scores/article.score.json\"\n---\n"
        + body,
        encoding="utf-8",
    )
    score = root / "_article_pipeline" / "scores" / "article.score.json"
    score.parent.mkdir(parents=True)
    score.write_text(
        json.dumps(
            {
                "disposition": "rewrite",
                "brief": {
                    "resolution": "Use the import-error command",
                    "facts_and_code_to_preserve": ["airflow dags list-import-errors"],
                },
            }
        ),
        encoding="utf-8",
    )
    return article


def test_rewrite_preserves_frontmatter_links_code_and_commands(tmp_path: Path) -> None:
    article = create_scored_article(tmp_path)
    result = rewrite_file(article, source_dir=tmp_path, client=EchoRewriteClient())
    updated = article.read_text(encoding="utf-8")
    assert frontmatter_value(updated, "Title") == "Airflow import debugging"
    assert frontmatter_value(updated, "Rewrite_Model") == "gemma-4-26B-A4B-it-QAT-Q4_0.gguf"
    assert "https://airflow.apache.org/docs/apache-airflow/stable/" in updated
    assert "```bash\nairflow dags list-import-errors\n```" in updated
    assert "Your prompt:" not in updated
    assert Path(result["backup"]).is_file()


def test_missing_protected_token_fails_integrity_check() -> None:
    protected_text, protected = protect_markdown("See [docs](https://example.test) and:\n```sh\nrun it\n```")
    first_token = next(iter(protected))
    with pytest.raises(ValueError, match="omitted"):
        restore_markdown(protected_text.replace(first_token, ""), protected)


def test_codex_rewrite_client_uses_gpt_6_luna_and_casual_colloquial_humorous_prompt() -> None:
    from article_rewriter import CodexRewriteClient
    from codex_provider import ProviderResult

    captured: list[str] = []

    class FakeProvider:
        model = "gpt-6-luna"

        def complete(self, prompt: str, **kwargs):
            captured.append(prompt)
            return ProviderResult(
                text="Rewritten casual section.",
                provider="codex-app-server",
                requested_model="gpt-6-luna",
                actual_model="gpt-6-luna",
                reasoning_effort="max",
                run_id="r1",
                prompt_sha256="p",
                output_sha256="o",
            )

    client = CodexRewriteClient(provider=FakeProvider())
    assert client.model == "gpt-6-luna"
    out = client.rewrite("Source text", {"topic": "Test"}, index=1, total=1)
    assert out == "Rewritten casual section."
    assert len(captured) == 1
    prompt_lower = captured[0].lower()
    assert "casual" in prompt_lower
    assert "colloquial" in prompt_lower
    assert "humor" in prompt_lower
    assert "as human as possible" in prompt_lower

