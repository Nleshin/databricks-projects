# AI Search Objects Info

End-to-end **RAG pipeline on Databricks** that turns PDF "object cards" (documentation describing storage objects such as tables, views, and pipelines) into searchable knowledge:

* PDF files are ingested from a Unity Catalog **Volume** into a **medallion architecture** (raw → bronze → stg → silver → gold), with a **Data Vault** pattern (hub + satellite) in the silver layer.
* AI functions (`ai_parse_document`, `ai_prep_search`) parse the documents and split them into retrieval chunks.
* A managed **Vector Search index** powers `search_objects_description`, a Unity Catalog SQL tool function used by a **tool-calling agent** (AI Playground export) to answer questions about data objects.

## Architecture

```mermaid
flowchart TD
    A[PDF object cards\nuploaded to UC Volume] --> B[volume_2_raw_loading\nCOPY INTO raw table]
    B --> C[raw_2_bronze_objects_loading\nCDC: mirror + journal, I/U flags]
    C --> D[bronze_2_stg_objects_loading\nai_parse_document, hash_diff]
    D --> E1[stg_2_silver_object_loading_hub\nMD5 surrogate keys]
    D --> E2[stg_2_silver_object_loading_satellite\nSCD Type 2]
    E2 --> F[silver_2_gold_objects_loading\nai_prep_search chunking]
    F --> G[(gold_layer.objects_description\nchunk table)]
    G --> H[(Vector Search index\nobjects_description_index)]
    H --> I[UC function\nsearch_objects_description]
    I --> J[Tool-calling agent\ndriver notebook]
```

## Data flow by layer

All tables live in the `nleshin_catalog` catalog.

| Layer / schema | Object | Purpose |
| --- | --- | --- |
| Volume | `/Volumes/nleshin_catalog/raw_layer/objects_description` | Landing zone for source PDFs (versioned as `<object_name>__v__<N>.pdf`) |
| `raw_layer` | `objects_description` | Binary files loaded from the volume with `COPY INTO` |
| `bronze_layer` | `objects_description_mirror` | Current state of each file (PK on `file_name`), merged via `MERGE` |
| `bronze_layer` | `objects_description_journal` | Append-only CDC journal with `operation_flag` (`I` = insert, `U` = update) |
| `stg_layer` | `objects_description` | Parsed content (`ai_parse_document`), `file_surrogate_key` = MD5 of file name, `hash_diff` = MD5 of content; rebuilt every run |
| `silver_layer` | `objects_description_hub` | Data Vault hub: business key (`file_name`) + surrogate key (MD5) |
| `silver_layer` | `objects_description_satellite` | Data Vault satellite with **SCD Type 2** history (`effective_from` / `effective_to`; `9999-12-31 23:59:59` marks the current row) |
| `gold_layer` | `objects_description` | Chunked documents for vector search: `object_id`, `chunk_id`, `chunk_text_for_embedding`, `chunk_text_for_returning` |
| `ai_layer` | `objects_description_index` | Managed Vector Search index (Delta Sync) over the gold table |
| `ai_layer` | `search_objects_description` | SQL function wrapping `vector_search()`; exposed as an agent tool |

## Notebooks (`src/notebooks/`)

* `raw__objects_description_volume_creating` — one-time setup: creates the raw volume; PDFs are then added from `source_documents/` via the UI.
* `volume_2_raw_loading` — `COPY INTO` new files from the volume into the raw table (BINARYFILE, merge schema).
* `raw_2_bronze_objects_loading` — full-joins the raw window against the bronze mirror, derives `operation_flag` (I/U), appends to the journal and merges into the mirror.
* `bronze_2_stg_objects_loading` — parses journal content with `ai_parse_document`, computes surrogate keys and `hash_diff`, keeps the latest version per file, overwrites the stg table.
* `stg_2_silver_object_loading_hub` — merges new business keys into the hub.
* `stg_2_silver_object_loading_satellite` — SCD Type 2 merge into the satellite on `hash_diff` change.
* `silver_2_gold_objects_loading` — chunks current satellite rows with `ai_prep_search`, replaces existing rows per `object_id` (delete + insert), and records `job_run_id`.
* `ai_tool_func_searching_objects_description` — creates the `ai_layer` schema, the Vector Search-backed UC function, and tests it.
* `driver` — tool-calling agent exported from AI Playground (`ResponsesAgent` + OpenAI SDK, `UCFunctionToolkit` / `VectorSearchRetrieverTool`), including MLflow logging, Agent Evaluation, and deployment steps.

## Orchestration

`src/pipelines/ai_objects_description_loading.yaml` defines the **`ai_objects_description_loading`** job (Declarative Automation Bundle resource):

* Task chain: `volume_2_raw_loading` → `raw_2_bronze_objects_loading` → `bronze_2_stg_objects_loading` → (`stg_2_silver_object_loading_hub`, `stg_2_silver_object_loading_satellite` in parallel).
* Schedule: every **15 minutes** (currently **paused**).
* Job parameters: `date_interval_end` (defaults to trigger time), `job_run_id`, `lookback_minutes` (default `15`), passed to the notebooks as widgets for incremental processing.
* Email notification on failure.

> The gold layer, Vector Search index, and agent are currently run manually from their notebooks.

## Project structure

```text
aI_search_objects_info/
├── README.md
├── source_documents/          # source PDF object cards
└── src/
    ├── ad-hoc.ipynb           # experiments
    ├── notebooks/             # pipeline steps (see above)
    └── pipelines/
        └── ai_objects_description_loading.yaml   # job definition
```

## How to run

1. Run `raw__objects_description_volume_creating` once and upload the PDFs into the volume.
2. Deploy and start the `ai_objects_description_loading` job (or run the notebooks in order, passing `date_interval_end`, `lookback_minutes`, and `job_run_id` as widget parameters).
3. Run `silver_2_gold_objects_loading` to refresh the gold chunks, then let the Delta Sync index update.
4. Query `nleshin_catalog.ai_layer.search_objects_description('<question>')` or use the `driver` agent notebook to search object descriptions with an LLM.
