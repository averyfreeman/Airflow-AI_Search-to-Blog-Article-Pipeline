from __future__ import annotations

import json
from pathlib import Path

from activity_pipeline import process_input
from article_rewriter import TRANSCRIPT_MARKER_RE
from content_article_surgeon import deterministic_conversation_cleanup
from takeout_adapters import iter_notebooklm_records, iter_workspace_records


def test_iter_workspace_records_parses_turns_cards_and_images(tmp_path: Path) -> None:
    ws_dir = tmp_path / "Takeout" / "Gemini in Workspace" / "Conversation History"
    ws_dir.mkdir(parents=True)
    img_path = ws_dir / "conversation_12345_turn_1_images_0.jpg"
    img_path.write_bytes(b"fake-jpg")

    conv_payload = {
        "title": "Where is Google drive folder on Android",
        "creation_time": "2026-09-08T16:18:00.000000+00:00",
        "last_modification_time": "2026-09-08T16:20:00.000000+00:00",
        "conversation_turns": [
            {
                "user_turn": {
                    "prompt": "Where is Google drive folder on my Android filesystem?",
                    "turn_index": 0,
                    "turn_last_modified": "2026-09-08T16:18:00.000000+00:00",
                }
            },
            {
                "system_turn": {
                    "images": ["conversation_12345_turn_1_images_0"],
                    "model_thoughts": [{"headline": "Thinking", "description": "Internal reasoning"}],
                    "text": [
                        {"data": "On Android, Google Drive manages its data privately rather than exposing a local folder."},
                        {"cards": [{"content": ""}, {"content": "Key Takeaway: Use folder sync apps if needed."}]},
                    ],
                    "turn_index": 1,
                    "turn_last_modified": "2026-09-08T16:19:00.000000+00:00",
                }
            },
        ],
    }
    conv_file = ws_dir / "conversation_12345.txt"
    conv_file.write_text(json.dumps(conv_payload), encoding="utf-8")

    records = list(iter_workspace_records(tmp_path))
    assert len(records) == 1
    rec = records[0]
    assert rec.source_product == "gemini_workspace"
    assert rec.title == "Where is Google drive folder on Android"
    assert "On Android, Google Drive manages its data privately" in rec.markdown_body
    assert "Key Takeaway: Use folder sync apps if needed." in rec.markdown_body
    assert "Internal reasoning" not in rec.markdown_body
    assert "conversation_12345_turn_1_images_0.jpg" in rec.attachments


def test_iter_notebooklm_records_includes_chat_and_skips_url_sources(tmp_path: Path) -> None:
    nb_dir = tmp_path / "Takeout" / "NotebookLM" / "Help me understand nix better"
    sources_dir = nb_dir / "Sources"
    sources_dir.mkdir(parents=True)

    (nb_dir / "Help me understand nix better metadata.json").write_text(
        json.dumps({"title": "Help me understand nix better", "metadata": {"createTime": "2026-08-18T17:00:00Z"}}),
        encoding="utf-8",
    )

    # 1. Valid GEMINI_CHAT source
    (sources_dir / "Reviewing Nix configurations metadata.json").write_text(
        json.dumps(
            {
                "title": "Reviewing Nix configurations",
                "metadata": {
                    "sourceAddedTimestamp": "2026-08-18T17:05:16.834126Z",
                    "originalSourceContentType": "SOURCE_CONTENT_TYPE_GEMINI_CHAT",
                },
            }
        ),
        encoding="utf-8",
    )
    (sources_dir / "Reviewing Nix configurations.html").write_text(
        "<p><strong>Timestamp</strong> : 2026-08-18 17:04:48\n"
        "<strong>User</strong> : How do I structure configuration.nix?\n"
        "<strong>Gemini</strong> :</p>\n"
        "<h4>Core Concepts</h4>\n"
        "<p>Nix configuration files declare the desired state of a system.</p>",
        encoding="utf-8",
    )

    # 2. Clipped URL source (should be skipped)
    (sources_dir / "External Guide metadata.json").write_text(
        json.dumps(
            {
                "title": "External Guide",
                "metadata": {
                    "sourceAddedTimestamp": "2026-08-18T18:00:00Z",
                    "originalSourceContentType": "SOURCE_CONTENT_TYPE_URL",
                },
            }
        ),
        encoding="utf-8",
    )
    (sources_dir / "External Guide.html").write_text("<p>Clipped web page</p>", encoding="utf-8")

    records = list(iter_notebooklm_records(tmp_path))
    assert len(records) == 1
    rec = records[0]
    assert rec.source_product == "notebooklm"
    assert "Reviewing Nix configurations" in rec.title
    assert "Nix configuration files declare the desired state" in rec.markdown_body
    assert "Timestamp" not in rec.markdown_body


def test_surgeon_and_rewriter_strip_notebooklm_and_workspace_markers(tmp_path: Path) -> None:
    sample = (
        "**Timestamp** : 2026-08-18 17:04:48\n"
        "**User** : How do I review Nix configs?\n"
        "**Gemini** :\n"
        "### Core Concepts\n\n"
        "Nix declarations are pure.\n"
    )
    cleaned, removed = deterministic_conversation_cleanup(sample)
    assert removed >= 2
    assert "**Timestamp**" not in cleaned
    assert "**Gemini**" not in cleaned
    assert "Nix declarations are pure." in cleaned
    assert not TRANSCRIPT_MARKER_RE.search(cleaned)
    assert TRANSCRIPT_MARKER_RE.search("Gemini:\n")


def test_process_input_renders_workspace_and_notebooklm_alongside_myactivity(tmp_path: Path) -> None:
    from takeout_adapters import discover_notebooklm_sources, discover_workspace_conversations

    ws_dir = tmp_path / "Takeout" / "Gemini in Workspace" / "Conversation History"
    ws_dir.mkdir(parents=True)
    conv_file = ws_dir / "conversation_999.txt"
    conv_file.write_text(
        json.dumps(
            {
                "title": "K3s networking debug",
                "creation_time": "2026-10-01T12:00:00+00:00",
                "conversation_turns": [
                    {"user_turn": {"prompt": "How to debug Flannel VXLAN on K3s?"}},
                    {"system_turn": {"text": [{"data": "Check `ip -d link show flannel.1` and UDP port 8472."}]}},
                ],
            }
        ),
        encoding="utf-8",
    )
    assert discover_workspace_conversations(tmp_path / "Takeout") == [conv_file]
    assert discover_notebooklm_sources(tmp_path / "Takeout") == []
    out_dir = tmp_path / "out"
    outputs = process_input(tmp_path / "Takeout", out_dir)
    assert len(outputs) == 1
    rendered = outputs[0].read_text(encoding="utf-8")
    assert "Source_Product: gemini_workspace" in rendered
    assert "flannel.1" in rendered
