"""Explicit network smoke test against public MTA feeds, using the generic API."""
import json
import os
from pathlib import Path
import tempfile
import duckdb
root = Path(__file__).resolve().parent.parent
with tempfile.TemporaryDirectory(prefix="vgi-gtfs-live-") as directory:
    os.environ["GTFS_SNAPSHOT_DB"] = str(Path(directory) / "snapshots.sqlite")
    os.environ["VGI_WORKER_SQLITE_PATH"] = str(Path(directory) / "sdk.sqlite")
    con = duckdb.connect()
    con.execute("CREATE EXTENSION REPOSITORY IF NOT EXISTS query.farm")
    con.execute("INSTALL AND LOAD vgi FROM query.farm")
    worker = str(root / "bin/vgi-gtfs-worker").replace("'", "''")
    con.execute(f"ATTACH 'gtfs' (TYPE vgi, LOCATION '{worker}')")
    schedule = os.environ.get("GTFS_LIVE_SCHEDULE", "https://rrgtfsfeeds.s3.amazonaws.com/gtfs_subway.zip")
    realtime = os.environ.get("GTFS_LIVE_REALTIME", "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/nyct%2Fgtfs")
    for function, source in [("stops", schedule), ("trip_updates", realtime), ("arrivals", realtime)]:
        rows = con.execute(f"SELECT count(*) FROM gtfs.main.{function}(?)", [source]).fetchone()[0]
        if function == "stops":
            assert rows > 0
        print(json.dumps({"function": function, "rows": rows, "live": True}))
    con.close()
