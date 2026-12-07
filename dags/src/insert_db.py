import duckdb
import glob
import os


db = duckdb.connect('seismic.duckdb')


# Create table if not exist
db.execute("""
    CREATE TABLE IF NOT EXISTS earthquake (
        source_id varchar,
        unid varchar PRIMARY KEY,
        source_catalog varchar,
        lastupdate timestamp,
        time timestamp,
        flynn_region varchar,
        lat double,
        lon double,
        depth double,
        evtype varchar,
        auth varchar,
        mag double,
        magtype varchar,
        file_name varchar
    )
""")

db.execute("INSTALL spatial")
db.execute("LOAD spatial")
try:
    db.execute("ALTER TABLE earthquake ADD COLUMN geom GEOMETRY")
except Exception as e:
    print(e)


for path in glob.glob("data/raw/*.json"):
    db.execute("""
    INSERT OR IGNORE INTO earthquake BY NAME
    SELECT properties.*,
           ST_Point(geometry.coordinates[1], geometry.coordinates[2]) AS geom,
           filename AS file_name
    FROM read_json_auto(?, filename = true)
""", [path])

db.close()


# Alternative
'''
-- Alternative
import glob
import logging
import os
import shutil

import duckdb

log = logging.getLogger(__name__)

os.makedirs("data/processed", exist_ok=True)
os.makedirs("data/failed", exist_ok=True)

with duckdb.connect("seismic.duckdb") as db:
    for path in glob.glob("data/raw/*.json"):
        try:
            db.execute("""
                INSERT OR IGNORE INTO earthquake BY NAME
                SELECT properties.*, to_json(geometry) AS geometry, filename AS file_name
                FROM read_json_auto(?, filename = true)
            """, [path])
        except duckdb.Error as e:
            log.error("Skipping %s: %s", path, e)
            shutil.move(path, os.path.join("data/failed", os.path.basename(path)))
            continue

        shutil.move(path, os.path.join("data/processed", os.path.basename(path)))
        '''