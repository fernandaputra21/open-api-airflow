# Docker Compose 101 (for running Apache Airflow)

This guide explains the Docker and Docker Compose concepts you need to run Apache Airflow locally for this project (see the [README](../README.md): Airflow → DuckDB → Snapshot → FastAPI → Map).

---

## 1. Core concepts

| Term | What it is | Analogy |
|---|---|---|
| **Image** | A read-only template containing an OS, Python, libraries and an app (e.g. `apache/airflow:3.4.0`). | A recipe or installer |
| **Container** | A running instance of an image. Isolated processes with their own filesystem. | A program started from the installer |
| **Volume / bind mount** | A way to share files between your computer and a container, or keep data after a container is deleted. | A shared folder |
| **Network** | Containers in the same Compose project can reach each other by **service name** (e.g. `postgres:5432`). | A private LAN |
| **Port mapping** | `"8080:8080"` exposes a container port on your machine (`host:container`). | Port forwarding |
| **Docker Compose** | A tool that starts several containers together from one YAML file (`docker-compose.yaml`). | A script that launches a whole system |

Why Compose for Airflow? Airflow is not one program. It is a group of services (web/API server, scheduler, workers, database, ...). Compose starts and connects all of them with one command.

> **Windows note:** Airflow does not run natively on Windows. Docker Desktop (with the WSL2 backend) runs Linux containers for you, which is the easiest way to run Airflow on Windows.

---

## 2. Anatomy of a `docker-compose.yaml`

A minimal example with two services:

```yaml
services:
  db:                                  # service name = hostname on the network
    image: postgres:16                 # which image to run
    environment:                       # environment variables inside the container
      POSTGRES_PASSWORD: secret
    volumes:
      - pgdata:/var/lib/postgresql/data   # named volume: data survives restarts

  app:
    image: python:3.12
    command: python /app/main.py       # what to run on start
    volumes:
      - ./src:/app                     # bind mount: ./src on your PC = /app in the container
    ports:
      - "8000:8000"                    # http://localhost:8000 on your PC → port 8000 in container
    depends_on:
      - db                             # start db before app

volumes:
  pgdata:                              # declare the named volume
```

Key ideas:
- **Paths inside a container are not Windows paths.** If `./data` is mounted to `/opt/airflow/data`, your code running in Airflow must use `/opt/airflow/data/...`, never `C:\Users\...`.
- **Bind mount** (`./folder:/path`) means changes on your PC appear immediately in the container, which is ideal for DAGs and code.
- **Named volume** (`name:/path`) means storage managed by Docker, which is good for databases like Postgres.
- **YAML anchors** (`&name`, `*name`, `<<:`) let you reuse a block of config. Airflow's compose file uses them heavily (see below).

---

## 3. Essential commands

Run these in the folder that contains `docker-compose.yaml`.

| Command | What it does |
|---|---|
| `docker compose up -d` | Create and start all services in the background (`-d` = detached) |
| `docker compose up <service>` | Start only one service (and its dependencies) |
| `docker compose ps` | List services, their status and health |
| `docker compose logs -f <service>` | Follow a service's logs (`Ctrl+C` to stop following) |
| `docker compose exec <service> bash` | Open a shell inside a running container |
| `docker compose restart <service>` | Restart a service (e.g. after changing requirements) |
| `docker compose stop` | Stop containers but keep them |
| `docker compose down` | Stop and remove containers and the network (volumes are kept) |
| `docker compose down -v` | Same as above **and delete volumes** (wipes Airflow's metadata database!) |
| `docker compose pull` | Download newer versions of the images |
| `docker compose config` | Print the final merged config (useful to check anchors and `.env` values) |

After editing `docker-compose.yaml`, run `docker compose up -d` again. Compose recreates only the services that changed.

---

## 4. Airflow's official Compose file

Airflow publishes a ready-made file. Download it rather than writing your own:

```
https://airflow.apache.org/docs/apache-airflow/stable/docker-compose.yaml
```

### Services it defines (Airflow 3.x)

| Service | Role |
|---|---|
| `postgres` | Airflow's **metadata database** (DAG runs, task states, users). *Not* where your seismic data goes. |
| `redis` | Message queue between the scheduler and workers (needed for CeleryExecutor) |
| `airflow-apiserver` | Web UI and REST API at **http://localhost:8080** (replaces the old `webserver` from Airflow 2) |
| `airflow-scheduler` | Decides which tasks should run and when |
| `airflow-dag-processor` | Parses the Python files in `dags/` |
| `airflow-worker` | **Actually runs your tasks** (Celery worker) |
| `airflow-triggerer` | Runs deferrable/async tasks |
| `airflow-init` | One-time setup: migrates the database and creates the admin user, then exits |
| `airflow-cli` | Optional (profile `debug`): run `airflow` CLI commands |
| `flower` | Optional (profile `flower`): UI to monitor Celery workers on port 5555 |

### The shared block: `x-airflow-common`

At the top of the file, `x-airflow-common: &airflow-common` defines settings shared by every Airflow service: the image, environment variables and volumes. Each service then reuses it with `<<: *airflow-common`. **To change something for all Airflow services (env vars, mounts), edit this block.**

Default mounts in that block:

```yaml
volumes:
  - ${AIRFLOW_PROJ_DIR:-.}/dags:/opt/airflow/dags
  - ${AIRFLOW_PROJ_DIR:-.}/logs:/opt/airflow/logs
  - ${AIRFLOW_PROJ_DIR:-.}/config:/opt/airflow/config
  - ${AIRFLOW_PROJ_DIR:-.}/plugins:/opt/airflow/plugins
```

### The `.env` file

Compose automatically reads a `.env` file next to `docker-compose.yaml` and substitutes `${VARIABLE}` values. Common ones:

| Variable | Purpose |
|---|---|
| `AIRFLOW_UID` | User ID for files created by containers. On Windows, use `50000`. |
| `AIRFLOW_IMAGE_NAME` | Override the Airflow image/version |
| `_AIRFLOW_WWW_USER_USERNAME` / `_PASSWORD` | Admin login (default `airflow` / `airflow`) |
| `_PIP_ADDITIONAL_REQUIREMENTS` | Extra pip packages installed when containers start (quick tests only) |

---

## 5. First run (step by step)

1. Install **Docker Desktop** and give it at least 4 GB of memory (8 GB recommended) in *Settings → Resources*.
2. In the project folder, download the official `docker-compose.yaml` (link above).
3. Create the folders Airflow mounts: `dags`, `logs`, `plugins`, `config`.
4. Create a `.env` file:
   ```
   AIRFLOW_UID=50000
   ```
5. Initialize the metadata database and admin user (wait until it exits with code 0):
   ```
   docker compose up airflow-init
   ```
6. Start everything:
   ```
   docker compose up -d
   ```
7. Check that all services are `healthy`:
   ```
   docker compose ps
   ```
8. Open **http://localhost:8080** and log in with `airflow` / `airflow`.

To stop: `docker compose down`. To reset completely: `docker compose down -v` (deletes the metadata DB; you will need step 5 again).

---

## 6. Adapting it for this project

Changes to the `x-airflow-common` block so Airflow can run the pipeline from the README:

```yaml
x-airflow-common:
  &airflow-common
  image: ${AIRFLOW_IMAGE_NAME:-apache/airflow:3.4.0}
  environment:
    &airflow-common-env
    # ... keep the existing variables, and change/add:
    AIRFLOW__CORE__LOAD_EXAMPLES: 'false'                          # hide the ~50 example DAGs
    PYTHONPATH: /opt/airflow                                       # makes `from include.x import ...` work
    _PIP_ADDITIONAL_REQUIREMENTS: ${_PIP_ADDITIONAL_REQUIREMENTS:-duckdb requests}
  volumes:
    - ${AIRFLOW_PROJ_DIR:-.}/dags:/opt/airflow/dags
    - ${AIRFLOW_PROJ_DIR:-.}/logs:/opt/airflow/logs
    - ${AIRFLOW_PROJ_DIR:-.}/config:/opt/airflow/config
    - ${AIRFLOW_PROJ_DIR:-.}/plugins:/opt/airflow/plugins
    - ${AIRFLOW_PROJ_DIR:-.}/include:/opt/airflow/include          # pipeline code
    - ${AIRFLOW_PROJ_DIR:-.}/data:/opt/airflow/data                # raw JSON + DuckDB files
```

Why each change:
- **`include/` mount + `PYTHONPATH`**: Airflow only adds `dags/`, `plugins/` and `config/` to Python's import path. Mounting `include/` under `/opt/airflow` and setting `PYTHONPATH=/opt/airflow` lets a DAG do `from include.load import upsert_events`.
- **`data/` mount**: DuckDB files and raw JSON live on your PC, so they survive container restarts and you can open them from a notebook. Inside Airflow the path is `/opt/airflow/data/seismic.duckdb`.
- **Mounted into every Airflow service**: tasks run in `airflow-worker`, not in the scheduler or API server, so the worker must see the same files.
- **`_PIP_ADDITIONAL_REQUIREMENTS`**: fine for learning, but packages are reinstalled on *every* start. The proper way is a small custom image:
  ```dockerfile
  FROM apache/airflow:3.4.0
  COPY requirements.txt /
  RUN pip install --no-cache-dir -r /requirements.txt
  ```
  Then replace `image:` with `build: .` in `x-airflow-common`.

### Adding the FastAPI service (later)

The API is just another service in the same file. It only needs the **serving snapshot**, mounted read-only (`:ro`):

```yaml
services:
  api:
    build:
      context: .
      dockerfile: Dockerfile.api
    ports:
      - "8000:8000"                                   # http://localhost:8000/docs
    environment:
      DB_PATH: /app/data/serving/seismic.duckdb
    volumes:
      - ./data/serving:/app/data/serving:ro           # read-only: the API can never write
    healthcheck:
      test: ["CMD", "curl", "--fail", "http://localhost:8000/health"]
      interval: 30s
      retries: 3
```

The API never mounts `data/seismic.duckdb` (the file Airflow writes). See [DuckDB 101 → Concurrency](duckdb-101.md#7-concurrency-the-most-important-rule) for why.

### Optional: a lighter setup for learning

The default file uses **CeleryExecutor** (Redis + separate workers), which is heavy for a laptop. For a single-machine learning setup you can switch to **LocalExecutor**: set `AIRFLOW__CORE__EXECUTOR: LocalExecutor`, remove the Celery-related variables, and delete the `redis`, `airflow-worker` and `flower` services (and `redis` from `depends_on`). Tasks then run inside the scheduler container.

---

## 7. Troubleshooting

| Symptom | Likely cause / fix |
|---|---|
| `port is already allocated` on 8080 | Another app uses the port. Change the mapping to `"8081:8080"`. |
| Containers keep restarting / `unhealthy` | Not enough memory for Docker. Increase it in Docker Desktop. Check `docker compose logs <service>`. |
| Login fails | `airflow-init` never completed. Run `docker compose up airflow-init` and check its output. |
| DAG doesn't appear in the UI | Syntax/import error. Check the UI's *DAG import errors* banner or `docker compose logs airflow-dag-processor`. New files can take ~30s+ to show up. |
| `ModuleNotFoundError: include` | `include/` not mounted or `PYTHONPATH` not set (section 6). |
| `ModuleNotFoundError: duckdb` | Package not installed in the image. Add it to `_PIP_ADDITIONAL_REQUIREMENTS` or the custom image, then `docker compose up -d`. |
| `FileNotFoundError` for a `C:\...` path | Code is using a Windows path. Inside containers use `/opt/airflow/...`. |
| `.sh` scripts fail with `\r` errors | Windows line endings. Save shell scripts with **LF** line endings. |
| Changes to `docker-compose.yaml` ignored | Run `docker compose up -d` again (a restart alone doesn't apply config changes). |

---

## 8. Cheat sheet

```bash
docker compose up airflow-init        # first time only
docker compose up -d                  # start
docker compose ps                     # status
docker compose logs -f airflow-worker # watch task execution
docker compose exec airflow-worker bash   # shell where tasks run
docker compose down                   # stop
docker compose down -v                # stop + wipe metadata DB
```

Further reading: [Running Airflow in Docker](https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/index.html) · [Compose file reference](https://docs.docker.com/reference/compose-file/)
