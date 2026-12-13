# Retail Data Generator

Standalone Python module for generating a stateful stream of synthetic retail changes. It runs locally and can also write to a Databricks Unity Catalog Volume mounted at `/Volumes/...`.

## Requirements

- Python 3.10 or newer.
- No mandatory third-party packages.
- Optional: `Faker` provides more realistic names, addresses, and descriptions. The generator has a standard-library fallback if Faker is absent. `faker-events` is not used.

Install the optional Faker extra with `python -m pip install -e ".[faker]"`.

## Run one batch

From the project root:

```bash
python -m retail_data_generator --config config.json
```

Each invocation generates one batch, commits its state, and exits. Schedule this command every five minutes in Databricks Jobs or another scheduler. Set the job's maximum concurrent runs to one because a shared state directory is intended for serial runs.

## Output

The default configuration writes changed customer records to CSV and changes for other entities to JSON arrays. Configure formats per entity under `generator.formats`; supported values are `csv`, `json`, and `jsonl`. JSONL writes one JSON event per line, which is useful for ingestion pipelines.

Every output record includes an `operation` (`CREATE`, `UPDATE`, or `DELETE`), `event_id`, `run_id`, `entity_id`, and `event_timestamp`. CREATE and UPDATE records contain the changed entity's resulting values. DELETE records contain the deactivated record with its identifying fields and inactive/unavailable marker. Files are grouped by entity under `output_path`, with run-specific names.

The initial run creates 100 customers and one product by default. Change these values under `initial`. Later batches use the ranges in `generation`; for example, `orders.create_min` and `orders.create_max`. Set the seed to an integer for repeatable pseudo-random choices, or to `null` for an unseeded run.

## State and recovery

The generator stores entity state and ID counters in `state_path/state.json`. Before publishing output files it writes a pending-run journal containing the candidate state and events. If a process stops during publication, the next invocation resumes that same run; output files are written through temporary files and atomically renamed where the filesystem supports it. Keep the state directory persistent between executions.

To start a separate simulation, point both `output_path` and `state_path` at new directories. Do not delete or edit the state file while a run is pending.

## Configuration

`config.json` is the complete example configuration. Paths may be local paths or mounted Databricks Volume paths. The default dataset includes customers, products, carts and cart items, orders and order items, payments, shipments, activity, and reviews. Relationship IDs are selected from entities already present in the saved state.

Customer activity distinguishes `event_timestamp` from `ingestion_timestamp`. Customer and product update/delete rates are probabilities between 0 and 1. The `data_quality` and `schema_evolution` sections can enable duplicate events, late activity timestamps, intentionally invalid landing records, and an extra `campaign_id` field on activity events. These landing-only scenarios do not corrupt the saved business state.

## Current implementation boundaries

The module does not configure Databricks Jobs, Auto Loader, Unity Catalog, or downstream tables. Physical-delete events, cart-to-order conversion, and dedicated payment retry/refund behavior are not implemented in this version.
