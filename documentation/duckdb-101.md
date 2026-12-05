# DuckDB 101 (as the storage layer for Airflow)

This guide explains what you need to know about DuckDB to use it as the data store in this project (see the [README](../README.md): Airflow → DuckDB → Snapshot → FastAPI → Map). Examples use the EMSC earthquake API data and **DuckDB 2.x**.

---

## 1. What DuckDB is

DuckDB is an **embedded, analytical (OLAP) SQL database**.

- **Embedded:** no server to install or run. It is a Python library (`pip install duckdb`) and the whole database is **one file** (e.g. `seismic.duckdb`), similar to SQLite.
- **Analytical (OLAP):** columnar storage and vectorized execution, which makes it fast at scans, aggregations, joins and window functions over many rows. It is *not* designed for many small concurrent writes (that's OLTP, e.g. Postgres/MySQL).
- **Reads files directly:** you can run SQL on JSON, CSV and Parquet files without loading them first.

### OLTP vs OLAP

| | OLTP (Postgres, MySQL) | OLAP (DuckDB, BigQuery, Snowflake) |
|---|---|---|
| Typical query | "Get/update order #123" | "Count earthquakes per region per day" |
| Storage | Row-oriented | Column-oriented |
| Writes | Many small, concurrent | Fewer, larger batches |
| Users | Many at once | Few writers, many readers |

### Data-warehouse features it has / lacks

| Has | Lacks |
|---|---|
| Full analytical SQL (window functions, CTEs, `PIVOT`, `QUALIFY`) | Multiple writer processes at the same time |
| ACID transactions, views, schemas, primary keys | Users, roles, permissions (access = whoever can read the file) |
| Direct queries on JSON/CSV/Parquet, S3/GCS via extensions | Distributed scale-out (single machine) |
| Extensions (spatial, Iceberg, Delta, Postgres scanner) | A network server (MotherDuck offers a hosted version) |

**In this project:** Airflow loads data into DuckDB in batches, and the API reads it. That fits DuckDB well, as long as you respect the single-writer rule ([section 7](#7-concurrency-the-most-important-rule)).

---

## 2. Connecting

```python
import duckdb

con = duckdb.connect()                                   # in-memory (gone when closed)
con = duckdb.connect("data/seismic.duckdb")              # file: created if missing, read-write
con = duckdb.connect("data/serving/seismic.duckdb", read_only=True)   # read-only

con.close()                                              # always close when done
```

Using a context manager closes the connection automatically:

```python
with duckdb.connect("data/seismic.duckdb") as con:
    con.execute("SELECT 42").fetchall()
```

Inside Airflow containers, use the container path: `/opt/airflow/data/seismic.duckdb` (see [Docker Compose 101](docker-compose-101.md#6-adapting-it-for-this-project)).

---

## 3. Running queries from Python

```python
# execute(): run SQL, then fetch
con.execute("SELECT count(*) FROM raw_events").fetchone()      # (123,)
con.execute("SELECT unid, mag FROM raw_events").fetchall()     # [(...), (...)]

# Parameters: use ? placeholders. Never build SQL with f-strings from user input.
con.execute("SELECT unid, mag FROM raw_events WHERE mag >= ?", [4.0]).fetchall()

# sql(): returns a "relation" you can print or convert
con.sql("SELECT * FROM raw_events LIMIT 5").show()             # pretty table
df = con.sql("SELECT * FROM raw_events").df()                  # pandas DataFrame (needs pandas)
```

> **DuckDB 2.x change:** relations from `con.sql(...)` no longer have `fetchone()`. Use `con.execute(...).fetchone()`, or `con.sql(...).fetchall()`.

Exploring a database:

```sql
SHOW TABLES;
DESCRIBE raw_events;
SELECT * FROM raw_events LIMIT 10;
```

---

## 4. Querying files directly

DuckDB can read JSON/CSV/Parquet as if they were tables. The EMSC API returns GeoJSON like this:

```json
{
  "type": "FeatureCollection",
  "features": [
    { "id": "...",
      "properties": { "unid": "20261124_0000041", "time": "2026-11-24T03:12:25Z",
                      "lastupdate": "...", "lat": -7.9, "lon": 127.4, "depth": 10.0,
                      "mag": 4.3, "magtype": "mb", "flynn_region": "KEPULAUAN BARAT DAYA, INDONESIA",
                      "auth": "BMG", "evtype": "ke" } }
  ]
}
```

Each file contains one `features` array, so `unnest` it to get one row per event:

```sql
SELECT p.unid, p.time, p.mag, p.flynn_region
FROM (
    SELECT unnest(features).properties AS p
    FROM read_json('data/raw/2026-11-24/run_001.json')
);
```

Other readers: `read_csv('file.csv')`, `read_parquet('folder/*.parquet')`. Globs (`*`) read many files at once.

---

## 5. Tables and types for this project

```sql
CREATE TABLE IF NOT EXISTS raw_events (
    unid          VARCHAR PRIMARY KEY,     -- EMSC unique event id
    event_time    TIMESTAMPTZ,             -- properties.time
    last_update   TIMESTAMPTZ,             -- properties.lastupdate
    lat           DOUBLE,
    lon           DOUBLE,
    depth_km      DOUBLE,
    mag           DOUBLE,
    mag_type      VARCHAR,
    region        VARCHAR,                 -- properties.flynn_region
    auth          VARCHAR,
    ev_type       VARCHAR,
    source_file   VARCHAR,                 -- which raw file the row came from
    loaded_at     TIMESTAMPTZ DEFAULT current_timestamp
);
```

### Time zones

EMSC times are in UTC (`...Z`). Use **`TIMESTAMPTZ`** (timestamp with time zone) so the exact moment is preserved.

- When you display a `TIMESTAMPTZ` value, DuckDB uses the session's time zone (your PC's zone by default, e.g. `+07` for WIB). It is the same instant, shown differently.
- Functions like `date_trunc('day', event_time)` also use the session time zone, so "a day" means a WIB day on a WIB machine and a UTC day in a UTC container. To get the same results everywhere, set it explicitly:
  ```sql
  SET TimeZone = 'UTC';         -- or 'Asia/Jakarta'
  ```
- Avoid casting to plain `TIMESTAMP`. That drops the zone and converts to local time, which silently shifts values.

### Common types

`VARCHAR` (text) · `INTEGER` / `BIGINT` · `DOUBLE` · `BOOLEAN` · `DATE` · `TIMESTAMPTZ` · `JSON` · `STRUCT` / `LIST` (nested data, e.g. what `read_json` produces).

---

## 6. Loading data idempotently (upsert)

**Idempotent** means running the same load twice gives the same result. This matters because Airflow retries failed tasks and you may re-run (backfill) old time windows.

Use the primary key with `INSERT ... ON CONFLICT`:

```sql
INSERT INTO raw_events
    (unid, event_time, last_update, lat, lon, depth_km, mag, mag_type, region, auth, ev_type, source_file)
SELECT p.unid, p.time, p.lastupdate, p.lat, p.lon, p.depth, p.mag,
       p.magtype, p.flynn_region, p.auth, p.evtype, ? AS source_file
FROM (SELECT unnest(features).properties AS p FROM read_json(?))
-- 1) keep only the newest version of each event *within this file*
QUALIFY row_number() OVER (PARTITION BY p.unid ORDER BY p.lastupdate DESC) = 1
-- 2) insert new events; update existing ones only if this version is newer
ON CONFLICT (unid) DO UPDATE SET
    event_time  = EXCLUDED.event_time,
    last_update = EXCLUDED.last_update,
    lat         = EXCLUDED.lat,
    lon         = EXCLUDED.lon,
    depth_km    = EXCLUDED.depth_km,
    mag         = EXCLUDED.mag,
    mag_type    = EXCLUDED.mag_type,
    region      = EXCLUDED.region,
    auth        = EXCLUDED.auth,
    ev_type     = EXCLUDED.ev_type,
    source_file = EXCLUDED.source_file
WHERE EXCLUDED.last_update > raw_events.last_update;
```

```python
con.execute(UPSERT_SQL, [raw_path, raw_path])   # source_file, file to read
```

How it works:
- `EXCLUDED` refers to the incoming row that conflicted.
- The `WHERE` clause prevents an **older** raw file (e.g. during a backfill) from overwriting a **newer** revision. EMSC revises magnitude and location after the first report.
- The `QUALIFY` step matters: if the same `unid` appears twice in one batch, DuckDB does **not** raise an error. It silently keeps the **first** row it sees, which might be the older version. Deduplicating first makes the newest one win.

There is also a shorthand, `INSERT OR REPLACE INTO raw_events ...`, which always overwrites. It's simpler, but it has no "only if newer" check.

---

## 7. Concurrency: the most important rule

> **One process can open a DuckDB file in read-write mode. While it has the file open, no other process can open it at all, not even read-only.**

| Situation | Works? |
|---|---|
| One process, many threads/cursors | ✅ |
| Several processes, **all** `read_only=True`, no writer | ✅ |
| One writer process + any other process opening the same file | ❌ |

What the failure looks like (from a second process while a writer is open):

```
IO Error: Cannot open file ".../seismic.duckdb": The process cannot access the file
because it is being used by another process.
File is already open in python.exe (PID 4232)
```

### What this means for this project

| Component | Opens | Mode |
|---|---|---|
| Airflow load task | `data/seismic.duckdb` | read-write |
| Airflow publish task | copies the file after the load has closed it | n/a |
| FastAPI | `data/serving/seismic.duckdb` | `read_only=True` |
| You in a notebook | `data/serving/seismic.duckdb` (or a copy) | `read_only=True` |

Rules to follow:
1. **Only one Airflow task writes**, and only one DAG run at a time (`max_active_runs=1`).
2. **Keep write connections short:** open, load, close. Don't keep a connection open across tasks.
3. **Readers use the snapshot**, never the file Airflow writes.
4. **Don't keep the main file open in a notebook** while Airflow runs, or the load task will fail with the error above.

### The WAL file and why closing matters

While a write connection is open, recent changes may sit in a **write-ahead log**, `seismic.duckdb.wal`, next to the database. Closing the connection **checkpoints** them into the main file and removes the `.wal`. You can also force this with `CHECKPOINT;`.

That's why the snapshot copy must happen **after** the writer closes. Copying only `seismic.duckdb` while a `.wal` exists would miss recent rows.

### Publishing the snapshot

```python
import os, shutil

def publish_snapshot(src="data/seismic.duckdb", serving_dir="data/serving"):
    os.makedirs(serving_dir, exist_ok=True)
    tmp = os.path.join(serving_dir, "seismic.tmp")
    dst = os.path.join(serving_dir, "seismic.duckdb")
    shutil.copyfile(src, tmp)   # 1. full copy to a temp file (writer must be closed)
    os.replace(tmp, dst)        # 2. atomic rename: readers see old OR new, never half
```

Opening the snapshot with `read_only=True` also protects it: any `INSERT` fails with `Cannot execute statement of type "INSERT" on database ... which is attached in read-only mode`.

> On Linux (inside Docker), `os.replace` works even if the API has the old snapshot open. The API keeps reading the old file until it opens a new connection. That's one reason the API should open a **short-lived connection per request**.

---

## 8. Views for the API (mart layer)

Views are saved queries. They store no data and always reflect the current table.

```sql
CREATE OR REPLACE VIEW daily_counts AS
SELECT date_trunc('day', event_time) AS day,
       count(*)  AS events,
       max(mag)  AS max_mag
FROM raw_events
GROUP BY ALL
ORDER BY day DESC;

CREATE OR REPLACE VIEW events_by_region AS
SELECT region, count(*) AS events, round(avg(mag), 2) AS avg_mag, max(mag) AS max_mag
FROM raw_events
GROUP BY ALL;

CREATE OR REPLACE VIEW significant_events AS
SELECT * FROM raw_events WHERE mag >= 5;

CREATE OR REPLACE VIEW latest_events AS
SELECT * FROM raw_events WHERE event_time >= now() - INTERVAL 7 DAY;
```

`GROUP BY ALL` is DuckDB shorthand for "group by every non-aggregated column".

Because views live inside the database file, they are included in the snapshot automatically.

---

## 9. Useful SQL for exploring earthquake data

```sql
-- Strongest 10 events
SELECT event_time, mag, region FROM raw_events ORDER BY mag DESC LIMIT 10;

-- Events per magnitude band
SELECT floor(mag) AS band, count(*) FROM raw_events GROUP BY ALL ORDER BY band;

-- Shallow vs deep (shallow quakes are usually more damaging)
SELECT CASE WHEN depth_km < 70 THEN 'shallow' WHEN depth_km < 300 THEN 'intermediate' ELSE 'deep' END AS depth_class,
       count(*), avg(mag)
FROM raw_events GROUP BY ALL;

-- Strongest event per region (QUALIFY filters on a window function)
SELECT region, event_time, mag
FROM raw_events
QUALIFY row_number() OVER (PARTITION BY region ORDER BY mag DESC) = 1;

-- Export to Parquet / CSV
COPY raw_events TO 'data/export/raw_events.parquet' (FORMAT parquet);
COPY (SELECT * FROM significant_events) TO 'data/export/significant.csv' (HEADER);
```

---

## 10. Common pitfalls

| Pitfall | Fix |
|---|---|
| `Cannot open file ... being used by another process` | Another process has it open for writing. Close the notebook connection, use the snapshot, or keep one writer. |
| Rows missing from the snapshot | Copied while the writer was open (data still in `.wal`). Copy only after closing. |
| Duplicate events / stale magnitudes | Use the primary key + `ON CONFLICT ... WHERE newer` + `QUALIFY` dedupe (section 6). |
| Times shifted by 7 hours | Used `TIMESTAMP` instead of `TIMESTAMPTZ`, or mixed time zones. Use `TIMESTAMPTZ` and set `TimeZone`. |
| `fetchone()` not found on a relation | DuckDB 2.x: use `con.execute(...).fetchone()`. |
| Windows path inside Airflow | Use `/opt/airflow/data/...` inside containers. |
| SQL built with f-strings | Use `?` parameters. |

---

## 11. Cheat sheet

```python
import duckdb
con = duckdb.connect("data/seismic.duckdb")                    # read-write (one process only)
con = duckdb.connect("data/serving/seismic.duckdb", read_only=True)

con.execute("SELECT ... WHERE mag >= ?", [4]).fetchall()
con.sql("SELECT ...").show()
con.sql("SELECT ...").df()

con.execute("CHECKPOINT")                                      # flush WAL into the main file
con.close()
```

```sql
SHOW TABLES;  DESCRIBE raw_events;
SELECT * FROM read_json('file.json');
INSERT ... ON CONFLICT (unid) DO UPDATE SET ... WHERE EXCLUDED.last_update > raw_events.last_update;
CREATE OR REPLACE VIEW v AS SELECT ...;
COPY t TO 'out.parquet' (FORMAT parquet);
SET TimeZone = 'UTC';
```

Further reading: [DuckDB documentation](https://duckdb.org/docs/) · [Concurrency](https://duckdb.org/docs/stable/connect/concurrency) · [Python API](https://duckdb.org/docs/stable/clients/python/overview)
