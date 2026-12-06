# open-api-airflow
Real-time Open API and apache airflow

Create datascrapper -> Insert to DuckDB -> Create Map

## Architecture

**Airflow → DuckDB → Snapshot → FastAPI → Map**

Earthquake events are pulled from the [EMSC FDSN event API](https://www.seismicportal.eu/fdsnws/event/1/) in short incremental batches (e.g. every 10 minutes), loaded into DuckDB, published as a read-only snapshot, and served through a FastAPI backend to a Leaflet map.

```
EMSC FDSN API
      │  extract (every ~10 min)
      ▼
data/raw/*.json                      one file per run, never modified
      │  load (upsert by unid)
      ▼
data/seismic.duckdb                  written by Airflow only
  ├─ raw_events                      flattened, deduplicated
  └─ mart views                      daily counts, by region, M≥5, ...
      │  publish snapshot (copy + atomic rename)
      ▼
data/serving/seismic.duckdb          read-only copy for the API
      │
      ▼
FastAPI backend                      REST + GeoJSON
      │
      ▼
Leaflet map (browser)                re-fetches /events.geojson periodically
```

### Pipeline steps (Airflow)

1. **Extract**: query the API for events *updated after* the start of the run's time window, within a bounding box (e.g. Indonesia: lat -11 to 6, lon 95 to 141). Events with `lastupdate` at or after the window end are dropped in code (the API has no `updatedbefore`). An HTTP 204 response means "no events" and is not an error. The raw JSON is saved to `data/raw/`.
2. **Load**: flatten the events and upsert them into DuckDB using `unid` as the primary key. A row is replaced only when the incoming `lastupdate` is newer, so reruns and backfills are idempotent and revised events (updated magnitude or location) win.
3. **Publish snapshot**: copy `data/seismic.duckdb` to a temp file, then atomically rename it to `data/serving/seismic.duckdb`.

### Why a snapshot?

While one process has a DuckDB file open for writing, no other process can open it, not even read-only. Airflow writes to the main file, and the API only reads the serving copy, so the two never conflict and the API never sees a half-written database.

### API (FastAPI)

| Endpoint | Purpose |
|---|---|
| `GET /health` | Status and data freshness (latest `loaded_at`) |
| `GET /events` | Filters: `start`, `end`, `min_mag`, `max_mag`, `bbox`, `region`; cursor pagination |
| `GET /events/{unid}` | Single event (`404` if not found) |
| `GET /events.geojson` | Same filters, as GeoJSON for the map |
| `GET /stats/daily` | Daily counts and max magnitude |
| `GET /stats/regions` | Counts and magnitudes by region |
| `GET /docs` | Auto-generated OpenAPI docs |

Backend practices: Pydantic schemas and query validation, settings from environment variables, cursor pagination on `(event_time, unid)`, `ETag`/`Cache-Control` based on snapshot time, consistent JSON errors, structured logging, and tests with FastAPI's `TestClient`.

## Project layout

```
open-api-airflow/
├── docker-compose.yaml        # Airflow + api service (Docker or WSL2 on Windows)
├── requirements.txt           # requests, duckdb, pytest
├── Dockerfile.api
├── dags/
│   └── seismic_pipeline.py    # (later) thin wrapper: extract → load → publish_snapshot
├── include/
│   ├── emsc_client.py         # fetch_events(), save_raw()
│   ├── load.py                # init_db(), parse_events(), upsert_events()
│   ├── publish.py             # snapshot copy + atomic rename
│   └── sql/
│       ├── 01_schema.sql      # raw_events table
│       └── 02_marts.sql       # daily_counts, events_by_region, significant_events, latest_events
├── api/
│   ├── main.py                # app factory, CORS, static files
│   ├── config.py              # Settings (pydantic-settings)
│   ├── db.py                  # read-only connection per request
│   ├── schemas.py             # Event, EventPage, DailyStat, RegionStat, Health
│   ├── routers/
│   │   ├── events.py          # /events, /events/{unid}, /events.geojson
│   │   └── stats.py           # /stats/daily, /stats/regions
│   └── static/index.html      # Leaflet map
├── data/                      # raw/, seismic.duckdb, serving/ (gitignored)
└── tests/
    ├── test_emsc_client.py
    ├── test_load.py
    ├── test_publish.py
    └── api/
```

Core logic lives in `include/` and `api/` so each piece can be run and tested on its own (e.g. from a notebook) before being scheduled with Airflow.

## Build order

1. `include/emsc_client.py`: fetch and save raw events
2. `include/sql/01_schema.sql` + `include/load.py`: load into DuckDB
3. `include/sql/02_marts.sql` + `include/publish.py`: views and snapshot
4. `api/`: REST endpoints, check them at `/docs`
5. `api/static/index.html`: Leaflet map using `/events.geojson`
6. `dags/seismic_pipeline.py` and `docker-compose.yaml`: schedule it with Airflow

# PERSONAL NOTES
Exception
└── requests.exceptions.RequestException      # parent of all requests errors
    ├── HTTPError                             # server replied with 4xx/5xx
    ├── ConnectionError                       # couldn't connect (DNS, refused)
    ├── Timeout                               # took too long
    └── ...