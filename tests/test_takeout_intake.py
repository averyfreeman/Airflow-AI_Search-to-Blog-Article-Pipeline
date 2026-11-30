import io
import json
import tarfile
from pathlib import Path

from takeout_intake import copy_takeout_tree, discover_input_roots, unarchive_takeout_archives


def test_copy_is_dry_run_by_default_and_skips_browser_indexes(tmp_path: Path) -> None:
    source = tmp_path / "data"
    destination = tmp_path / "inbox"
    record = source / "Takeout-20260913" / "Takeout" / "My Activity" / "AI Mode" / "MyActivity.json"
    record.parent.mkdir(parents=True)
    record.write_text("[]", encoding="utf-8")
    (source / "Takeout-20260913" / "archive_browser.html").write_text("index", encoding="utf-8")
    (source / "Takeout-20260913" / ".git").mkdir()
    (source / "Takeout-20260913" / ".git" / "config").write_text("secret", encoding="utf-8")

    planned = copy_takeout_tree(source, destination)
    assert planned[0].action == "copy"
    assert not destination.exists()
    assert discover_input_roots(source) == [source.resolve()]

    applied = copy_takeout_tree(source, destination, dry_run=False)
    assert applied[0].sha256
    assert (destination / record.relative_to(source)).read_text(encoding="utf-8") == "[]"
    assert not (destination / "Takeout-20260913" / "archive_browser.html").exists()
    manifest = json.loads((destination / "_article_pipeline" / "intake_manifest.json").read_text())
    assert manifest["files"][0]["sha256"] == applied[0].sha256


def test_unarchive_takeout_archives_extracts_multipart_tgz_into_dated_dir(tmp_path: Path) -> None:
    archives_dir = tmp_path / "ai-search-articles-archives"
    archives_dir.mkdir()
    data_dir = tmp_path / "data"
    data_dir.mkdir()

    for idx, rel_name in enumerate(
        [
            "Takeout/My Activity/AI Mode/MyActivity.json",
            "Takeout/Gemini in Workspace/Conversation History/conversation_1.txt",
        ],
        start=1,
    ):
        tgz_path = archives_dir / f"takeout-20261115T070207Z-{idx}-001.tgz"
        with tarfile.open(tgz_path, "w:gz") as tf:
            payload = b"[]"
            info = tarfile.TarInfo(name=rel_name)
            info.size = len(payload)
            tf.addfile(info, io.BytesIO(payload))

    plan = unarchive_takeout_archives(archives_dir, data_dir, dry_run=True)
    assert len(plan) == 2
    assert all(item["action"] == "extract" for item in plan)
    assert not (data_dir / "Takeout-20261115").exists()

    applied = unarchive_takeout_archives(archives_dir, data_dir, dry_run=False)
    assert len(applied) == 2
    assert (data_dir / "Takeout-20261115" / "Takeout" / "My Activity" / "AI Mode" / "MyActivity.json").is_file()
    assert (
        data_dir / "Takeout-20261115" / "Takeout" / "Gemini in Workspace" / "Conversation History" / "conversation_1.txt"
    ).is_file()

    # Second run is idempotent ("unchanged")
    rerun = unarchive_takeout_archives(archives_dir, data_dir, dry_run=False)
    assert all(item["action"] == "unchanged" for item in rerun)


