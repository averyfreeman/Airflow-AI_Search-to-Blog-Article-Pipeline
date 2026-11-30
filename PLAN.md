# Host Daemon Codex Runtime & Multi-Format Takeout Pipeline Implementation Plan

> **For agentic workers:** Use `subagent-driven-development` (fresh subagent per task) or `executing-plans` (inline execution) to implement this plan task-by-task.

**Goal:** Connect `Airflow-pipeline-for-ai-search` to the host's running Codex `app-server` daemon (`gpt-6-luna`), enforce a casual/colloquial/humorous human writing voice, add adapters for `Gemini in Workspace` and `NotebookLM`, and unarchive and process the new Takeout `.tgz` archives from `../ai-search-articles-archives` into validated articles.
**Spec:** `docs/specs/2026-11-15-daemon-takeout-adapters-design.md`

## Global Constraints
- Default model must be `gpt-6-luna` (`MODEL_ID = "gpt-6-luna"`).
- Article writing tone must be casual, very colloquial, inject humor frequently, and read as human as possible while preserving all `__PRESERVED_CODE_*__` blocks, `__PRESERVED_URL_*__` links, and factual accuracy.
- Never stage raw Takeout data (`data/`, `inbox/`, `staging/`), secrets, or `.venv`.
- All 23 taxonomy categories in `taxonomy.py` remain the single source of truth.

## Review Focus
- Daemon socket proxy fallback when socket does or does not exist.
- Accurate parsing of `Gemini in Workspace` (`conversation_*.txt`) and `NotebookLM` (`Sources/*.html` + `* metadata.json`) without ingesting third-party URLs (`SOURCE_CONTENT_TYPE_URL`) or leaking transcript markers (`Timestamp :`, `User :`, `Gemini :`).
- Anti-traversal / symlink validation when unarchiving `../ai-search-articles-archives/*.tgz`.

---

### Task 1: Rebuild Linux `.venv`, update `prompt_policy.py` (`gpt-6-luna` + casual/colloquial/humorous voice), and fix Linux portability

**Blocked by:** None (can start immediately)

**Files:**
- Modify: `prompt_policy.py`
- Modify: `article_rewriter.py`
- Modify: `airflow/compose.yaml`
- Modify: `public_interest_scorer.py`
- Modify: `requirements.txt`
- Modify: `requirements-dev.txt`
- Test: `tests/test_prompt_policy.py`
- Test: `tests/test_codex_gateway.py`
- Test: `tests/test_codex_provider.py`
- Test: `tests/test_article_rewriter.py`

**Interfaces:**
- Consumes: `prompt_policy.MODEL_ID`, `prompt_policy.WRITING_TONE`, `prompt_policy.with_tone`
- Produces: `MODEL_ID = "gpt-6-luna"`, `WRITING_TONE = "casual, very colloquial, frequently humorous, and as human as possible"`, updated `article_rewriter.py` prompts and Linux-portable `airflow/compose.yaml`

- [ ] **Step 1: Rebuild `.venv` on Linux with `uv` and write failing tests for `gpt-6-luna` and the new casual/colloquial/humorous voice**
- [ ] **Step 2: Run `pytest` to verify the tests fail on the old model/tone**
- [ ] **Step 3: Update `prompt_policy.py`, `article_rewriter.py`, `airflow/compose.yaml`, `public_interest_scorer.py`, and requirements files**
- [ ] **Step 4: Run `pytest` to verify all tests pass**

---

### Task 2: Connect `CodexProvider` to the running host `codex app-server` daemon via `proxy --sock`

**Blocked by:** Task 1

**Files:**
- Modify: `codex_provider.py`
- Test: `tests/test_codex_provider.py`

**Interfaces:**
- Consumes: `openai_codex.CodexConfig`
- Produces: `CodexProvider._build_codex_config()` and `resolve_daemon_socket()` routing requests through `codex app-server proxy --sock <socket_path>` when the host daemon socket exists, with fallback to stdio spawn.

- [ ] **Step 1: Write failing unit tests in `tests/test_codex_provider.py` verifying daemon proxy config construction when socket exists vs fallback when absent**
- [ ] **Step 2: Run `pytest tests/test_codex_provider.py` to confirm failure**
- [ ] **Step 3: Implement daemon socket detection and `launch_args_override` in `codex_provider.py`**
- [ ] **Step 4: Run `pytest tests/test_codex_provider.py` to confirm pass**

---

### Task 3: Build `takeout_adapters.py` for `Gemini in Workspace` and `NotebookLM` and wire into `activity_pipeline.py` & `content_article_surgeon.py`

**Blocked by:** Task 1

**Files:**
- Create: `takeout_adapters.py`
- Modify: `activity_pipeline.py`
- Modify: `content_article_surgeon.py`
- Modify: `article_rewriter.py`
- Test: `tests/test_takeout_adapters.py`

**Interfaces:**
- Consumes: `activity_pipeline.ActivityRecord`, `activity_pipeline.deterministic_html_to_markdown`
- Produces: `takeout_adapters.iter_workspace_records(root: Path)`, `takeout_adapters.iter_notebooklm_records(root: Path)`, integrated into `activity_pipeline.process_input()` and marker regexes in `content_article_surgeon.py` / `article_rewriter.py`.

- [ ] **Step 1: Write failing tests in `tests/test_takeout_adapters.py` for `Gemini in Workspace` JSON-in-txt turns, `NotebookLM` chat/markdown sources (skipping `SOURCE_CONTENT_TYPE_URL`), and transcript marker stripping**
- [ ] **Step 2: Run `pytest tests/test_takeout_adapters.py` to confirm failure**
- [ ] **Step 3: Implement `takeout_adapters.py` and integrate into `activity_pipeline.py`, `content_article_surgeon.py`, and `article_rewriter.py`**
- [ ] **Step 4: Run `pytest` to confirm all tests pass**

---

### Task 4: Extend `takeout_intake.py` to unarchive `../ai-search-articles-archives/*.tgz` into `data/` & `inbox/`

**Blocked by:** Task 3

**Files:**
- Modify: `takeout_intake.py`
- Test: `tests/test_takeout_intake.py`

**Interfaces:**
- Consumes: `activity_pipeline.validate_archive`, `activity_pipeline.extract_archive`
- Produces: `takeout_intake.unarchive_takeout_archives(archive_dir: Path, data_dir: Path, *, dry_run: bool = True)` and CLI `--archive-source` support.

- [ ] **Step 1: Write failing tests in `tests/test_takeout_intake.py` for discovering and extracting `.tgz` archives into dated `Takeout-YYYYMMDD` directories and staging into `inbox/`**
- [ ] **Step 2: Run `pytest tests/test_takeout_intake.py` to confirm failure**
- [ ] **Step 3: Implement `unarchive_takeout_archives` and `--archive-source` in `takeout_intake.py`**
- [ ] **Step 4: Run `pytest tests/test_takeout_intake.py` to confirm pass**

---

### Task 5: Unarchive `../ai-search-articles-archives`, run the pipeline with `gpt-6-luna` via the host daemon, and verify `mdx-articles`

**Blocked by:** Tasks 2, 3, 4

**Files:**
- Modify: `dags/google_takeout_articles.py` (if needed for archive/publish paths)
- Verify: `../ai-search-articles-archives/takeout-20261115T070207Z-*.tgz` -> `data/Takeout-20261115` -> `inbox/` -> `staging/` -> published articles

**Interfaces:**
- Consumes: `takeout_intake.py`, `activity_pipeline.py`, `content_article_surgeon.py`, `public_interest_scorer.py`, `article_rewriter.py`, `validate_content.py`
- Produces: Extracted `data/Takeout-20261115`, normalized & rewritten articles using `gpt-6-luna` over the host Codex daemon, passing `validate_content.py` and `pytest`.

- [ ] **Step 1: Run `takeout_intake.py` against `../ai-search-articles-archives` (`--apply`) to unarchive the Nov 15 `.tgz` files into `data/Takeout-20261115` and stage into `inbox/`**
- [ ] **Step 2: Normalize records with `activity_pipeline.py` and run `content_article_surgeon.py`, `public_interest_scorer.py`, and `article_rewriter.py` via the host Codex daemon (`gpt-6-luna`)**
- [ ] **Step 3: Publish and validate articles with `migrate_taxonomy.py --dry-run`, `validate_content.py`, and `pytest tests`, and verify `mdx-articles` build/tests**
