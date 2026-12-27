# UrbanFlow Dashboard Deployment (Streamlit Community Cloud)

The hosted UrbanFlow dashboard is a **read-only demo snapshot** (`demo_data/`) exported from the local Delta Lakehouse (`data/delta/`). The full ingestion, PySpark/Delta Lake, and Apache Airflow pipeline runs locally in Docker.

## Architecture & Data Modes

`URBANFLOW_DATA_MODE` controls where [`dashboard/urbanflow_dash/data.py`](../dashboard/urbanflow_dash/data.py) reads from:
- **`local`**: Reads Delta Lake tables under `data/delta/` via `deltalake` (used in Docker Compose locally).
- **`demo`**: Reads compressed `zstd` Parquet tables and sanitized JSON reports under `demo_data/` via `pyarrow.dataset` with column projection and predicate pushdown (used on Streamlit Community Cloud).
- **Auto-detect (default when `URBANFLOW_DATA_MODE` is unset):** Selects `local` if `data/delta/gold/observation_congestion/_delta_log` exists, otherwise `demo`.

## Building / Refreshing `demo_data/`

Run the exporter locally whenever `data/delta/` is updated:

```bash
docker compose run --rm -v ./demo_data:/app/demo_data -v ./scripts:/app/scripts:ro dashboard python scripts/export_demo_snapshot.py
```

- **Size budget:** Total snapshot size must stay **< 60 MB** and every individual file **< 45 MB** (GitHub warns at 50 MB). Current snapshot is **17.74 MB** across 17 files (largest file: `observation_congestion.parquet` at **10.19 MB**), sorted by `link_id` and `data_as_of_local` so PyArrow row-group pruning keeps memory well below Streamlit Community Cloud's ~1 GB limit.
- **Manifest & checksums:** `demo_data/MANIFEST.json` records every exported file's source table, pinned Delta version, row count, byte size, and SHA-256 checksum.

## Streamlit Community Cloud Setup

Per the [Streamlit Community Cloud documentation](https://docs.streamlit.io/deploy/streamlit-community-cloud/deploy-your-app):
- **Theme & viewer config:** Stored at the repo root [`.streamlit/config.toml`](../.streamlit/config.toml) (`toolbarMode = "viewer"`, dark theme).
- **Dependencies:** Minimal dashboard-only [`dashboard/requirements.txt`](../dashboard/requirements.txt) next to the entrypoint (`streamlit`, `pyarrow`, `pandas`, `plotly`, `pydeck`, `pyyaml` — no PySpark, Airflow, or `deltalake`).
- **Deployment settings in Streamlit Community Cloud:**
  - **Repository:** `IshaVishwas/urbanflow`
  - **Branch:** `main`
  - **Main file path:** `dashboard/app.py`
  - **Python version (Advanced settings):** `3.12`

## Running Locally in Demo Mode (Cloud Simulation)

```bash
URBANFLOW_DATA_MODE=demo streamlit run dashboard/app.py
```

To run the parity and demo-mode test suite:

```bash
# CI-safe (demo mode only, no data/ required):
pytest tests/dashboard/test_demo_parity.py -m "not local_data" -v

# Full local-vs-demo parity inside Docker:
docker compose run --rm dashboard pytest tests/dashboard -v
```
