# Design: Host Daemon Codex Runtime, Multi-Format Takeout Adapters & Casual/Humorous Article Pipeline

**Date:** 2026-11-15  
**Target Repositories:**
- `/home/avery/build/my-repos/AI_Search_site/Airflow-pipeline-for-ai-search`
- `/home/avery/build/my-repos/AI_Search_site/mdx-articles`
- `/home/avery/build/my-repos/AI_Search_site/ai-search-articles-archives`

---

## 1. Intent & Why

Make the Google Takeout to Blog Article pipeline and its companion Next.js web application (`UnixGreybeard.Org`) work seamlessly on this Linux host so that new Takeout archives in `../ai-search-articles-archives` (`takeout-20261115T070207Z-1-001.tgz` and `takeout-20261115T070207Z-2-001.tgz`) are safely unarchived, normalized across all relevant Google AI formats (`AI Mode`, `Gemini Apps`, `Gemini in Workspace`, and `NotebookLM`), scored, and rewritten into articles using the host's running remote-enabled Codex `app-server` daemon (`0.169.0`), defaulting to `gpt-6-luna` with a casual, very colloquial, frequently humorous, and distinctly human writing voice.

---

## 2. Goals, Non-Goals & Anti-Goals

### Goals
1. **Linux Environment & Runtime Readiness**:
   - Rebuild the broken macOS `.venv` in `Airflow-pipeline-for-ai-search` as a native Linux virtualenv with `openai-codex==0.169.0` and passing `pytest` suite.
   - Replace legacy `/Users/avery/...` paths and add `extra_hosts: ["host.docker.internal:host-gateway"]` in `airflow/compose.yaml`.
   - Sync the `mdx-articles/content/pipeline` submodule and connect published article output to `mdx-articles/content/articles`.
2. **Host Codex App-Server Daemon Integration (`codex_provider.py`)**:
   - Connect `CodexProvider` to the running host `codex app-server` daemon (`~/.codex/app-server-control/app-server-control.sock`) via `codex app-server proxy --sock <sock>`, avoiding cold-spawning a new server binary per turn while preserving automatic fallback to stdio spawn if the daemon socket is absent.
3. **Model & Voice Policy (`prompt_policy.py`, `article_rewriter.py`, `content_article_surgeon.py`)**:
   - Set default model `MODEL_ID = "gpt-6-luna"` across `prompt_policy.py`, `airflow/compose.yaml`, and tests.
   - Update `WRITING_TONE` and rewriter prompts so generated articles are casual, very colloquial, inject humor frequently, and read "as human as possible" (like a witty, battle-hardened engineer chatting with a friend) while still preserving code blocks, URLs, commands, and factual accuracy.
4. **Unarchiving `../ai-search-articles-archives` (`takeout_intake.py`)**:
   - Extend `takeout_intake.py` so it can discover and safely unarchive `.tgz` / `.tar.gz` / `.zip` archives from `../ai-search-articles-archives` into `data/Takeout-20261115/` (using `validate_archive` and `extract_archive` anti-traversal/symlink checks) and stage into `inbox/`.
5. **Multi-Format Takeout Adapter (`takeout_adapters.py` + `activity_pipeline.py` + `content_article_surgeon.py`)**:
   - Add a dedicated `takeout_adapters.py` module that parses the distinct schemas found in the Nov 15 Takeout archive into canonical `ActivityRecord` instances:
     - **Gemini in Workspace** (`Takeout/Gemini in Workspace/Conversation History/conversation_*.txt`): JSON objects with `conversation_turns[].user_turn.prompt` and `conversation_turns[].system_turn.text[].data` / `cards[].content`, plus turn image attachments (`conversation_*_turn_*_images_*.jpg`).
     - **NotebookLM** (`Takeout/NotebookLM/<Notebook>/Sources/*.html` + `* metadata.json`): Paired metadata + HTML files where `originalSourceContentType == "SOURCE_CONTENT_TYPE_GEMINI_CHAT"` (or `"SOURCE_CONTENT_TYPE_MARKDOWN"`), skipping third-party web clipper saves (`SOURCE_CONTENT_TYPE_URL`), and stripping `Timestamp :` / `User :` / `Gemini :` transcript headers.

### Non-Goals
- Modifying the 23-category taxonomy ceiling in `taxonomy.py` (all new source products map to existing categories and store their provenance in `Source_Product`).
- Ingesting third-party web pages saved into NotebookLM (`SOURCE_CONTENT_TYPE_URL`) as original articles.
- Ingesting raw YouTube comment CSVs or Chrome extension JSONs from part 2 of the Takeout archive.

### Anti-Goals
- Reading `~/.codex/auth.json` directly or bypassing the privacy gate (`privacy_filter.py`).
- Allowing humorous/colloquial rewriting to hallucinate commands, drop `PRESERVED_CODE` / `PRESERVED_URL` placeholders, or leak transcript markers (`Your prompt:`, `User:`, `Gemini:`) into published articles.

---

## 3. Approaches Considered

### Option A (Selected): Daemon-Proxy Provider Seam + Dedicated `takeout_adapters.py` Module
- **Description**: Keep `openai-codex` SDK as the protocol client in `CodexProvider`, passing `launch_args_override=(codex_bin, "app-server", "proxy", "--sock", str(socket_path))` whenever the host daemon control socket exists. Extract `takeout_adapters.py` to normalize `Gemini in Workspace` and `NotebookLM` exports into `ActivityRecord` objects consumed by `activity_pipeline.py`. Extend `takeout_intake.py` to unarchive `.tgz` files from `../ai-search-articles-archives`.
- **Trade-offs**: Cleanest separation of concerns; reuses the warm host daemon (`0.169.0`) with zero protocol duplication; keeps `activity_pipeline.py` focused on rendering and idempotency while `takeout_adapters.py` handles format quirks.

### Option B: Custom Raw Unix-Socket JSON-RPC Client
- **Description**: Replace `openai_codex` with bespoke socket framing in `codex_provider.py`.
- **Trade-offs**: Rejected because `codex app-server proxy` already bridges stdio to the control socket cleanly and preserves full `openai-codex` SDK type validation.

### Option C: Container-Only Airflow Extraction
- **Description**: Only extract archives inside Docker Airflow runs without host unarchiving into `data/`.
- **Trade-offs**: Rejected because unarchiving `../ai-search-articles-archives` into `data/Takeout-20261115` and `inbox/` makes the data immediately inspectable and usable by both host CLI runs and Airflow DAG runs.

---

## 4. Detailed Architecture & Component Design

### 4.1 `prompt_policy.py` & `article_rewriter.py` (Model & Voice)
- `MODEL_ID = "gpt-6-luna"`
- `REASONING_EFFORT = "max"`
- `WRITING_TONE = "casual, very colloquial, frequently humorous, and as human as possible"`
- Update `CodexRewriteClient.rewrite` and `LocalRewriteClient.rewrite` in `article_rewriter.py` so the prompt explicitly instructs the writer to:
  - Write in a relaxed, conversational, very colloquial first-person or peer-to-peer human voice.
  - Inject natural humor, self-deprecating wit, and lively asides frequently so it reads like a real human telling a story rather than an AI summary.
  - Keep every technical command, code block (`__PRESERVED_CODE_*__`), link (`__PRESERVED_URL_*__`), and factual caveat intact.
- Expand `TRANSCRIPT_MARKER_RE` in `article_rewriter.py` and `CONVERSATION_MARKER_*` in `content_article_surgeon.py` to also strip `Timestamp : ...`, `User :`, and `Gemini :` markers from NotebookLM and Workspace transcripts.

### 4.2 `codex_provider.py` (Host Daemon Proxy Connection)
- Add `DEFAULT_DAEMON_SOCKET = Path.home() / ".codex" / "app-server-control" / "app-server-control.sock"` (overridable via `CODEX_APP_SERVER_SOCKET` and toggleable via `CODEX_USE_DAEMON=true` default).
- In `CodexProvider._build_config()`:
  - Resolve the `codex` binary (`self.codex_bin` or `shutil.which("codex")` or SDK bundled binary).
  - If the daemon control socket exists (`socket_path.exists()`), configure `CodexConfig(codex_bin=..., launch_args_override=(resolved_bin, "app-server", "proxy", "--sock", str(socket_path)))`.
  - Otherwise, fall back to standard `CodexConfig(codex_bin=self.codex_bin)`.

### 4.3 `takeout_intake.py` (Unarchiving `../ai-search-articles-archives`)
- Add `unarchive_takeout_archives(archive_dir: Path, data_dir: Path, *, dry_run: bool = True) -> list[dict[str, Any]]`:
  - Scans `archive_dir` (e.g., `../ai-search-articles-archives`) for `takeout-*.tgz` / `.tar.gz` / `.zip`.
  - Groups multi-part archives by timestamp prefix (e.g., `takeout-20261115T070207Z` -> `data/Takeout-20261115`).
  - Validates each archive with `validate_archive()` (preventing zip-slip / symlink attacks) and extracts into `data/Takeout-YYYYMMDD/` when `--apply` is passed.
- Allow `takeout_intake.py` CLI (`--archive-source ../ai-search-articles-archives`) or direct `.tgz` source paths to unarchive into `data/` and stage into `inbox/`.

### 4.4 `takeout_adapters.py` (Workspace & NotebookLM Parsers)
- Define `SourceProduct = Literal["ai_mode", "gemini_apps", "gemini_workspace", "notebooklm"]`.
- **Gemini in Workspace Adapter (`iter_workspace_records(root: Path) -> Iterator[ActivityRecord]`)**:
  - Finds `**/Gemini in Workspace/Conversation History/conversation_*.txt`.
  - Parses JSON with keys `title`, `creation_time`, `last_modification_time`, `conversation_turns`.
  - Extracts each turn's `user_turn.prompt` and `system_turn.text` (`[{"data": ...}]` or `[{"cards": [{"content": ...}]}]`), skipping internal `model_thoughts` and raw Drive workflow diff blobs when empty of prose, and attaches `system_turn.images` (`<stem>.jpg` in the same folder).
  - Builds deterministic `source_record_id` and `content_hash`, setting `source_product="gemini_workspace"`.
- **NotebookLM Adapter (`iter_notebooklm_records(root: Path) -> Iterator[ActivityRecord]`)**:
  - Finds `**/NotebookLM/*/*.json` and `**/NotebookLM/*/Sources/* metadata.json`.
  - Filters for `originalSourceContentType` in `{"SOURCE_CONTENT_TYPE_GEMINI_CHAT", "SOURCE_CONTENT_TYPE_MARKDOWN"}` (skipping `SOURCE_CONTENT_TYPE_URL` web clips).
  - Reads the sibling `.html` file, converts HTML to Markdown via `deterministic_html_to_markdown`, strips leading `**Timestamp** : ...`, `**User** :`, `**Gemini** :` scaffolding, prefixes title with the parent Notebook title when helpful, and emits `ActivityRecord(source_product="notebooklm", ...)`.
- Integrate `iter_workspace_records` and `iter_notebooklm_records` into `activity_pipeline.process_input()` so any archive or directory containing `MyActivity.json`, `Gemini in Workspace`, or `NotebookLM` is normalized in one pass.
