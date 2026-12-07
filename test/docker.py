"""Smoke-test the locally built image via stock DuckDB and HTTP."""
import subprocess
import time
import urllib.request
import duckdb

container = subprocess.check_output([
    "docker", "run", "--rm", "-d", "-p", "127.0.0.1::8000", "vgi-gtfs:local"
], text=True).strip()
try:
    address = subprocess.check_output(["docker", "port", container, "8000/tcp"], text=True).strip()
    url = "http://" + address
    for attempt in range(40):
        try:
            with urllib.request.urlopen(urllib.request.Request(url + "/health", method="HEAD"), timeout=2) as r:
                if r.status == 200:
                    break
        except OSError:
            time.sleep(0.25)
    else:
        raise RuntimeError("container health check failed")
    con = duckdb.connect()
    con.execute("CREATE EXTENSION REPOSITORY IF NOT EXISTS query.farm")
    con.execute("INSTALL AND LOAD vgi FROM query.farm")
    con.execute("INSTALL AND LOAD httpfs")
    con.execute(f"ATTACH 'gtfs' (TYPE vgi, LOCATION '{url}')")
    assert con.execute("SELECT count(*) FROM gtfs.main.arrivals('sample:realtime')").fetchone() == (3,)
    assert con.execute("SELECT stop_id FROM gtfs.main.stops('sample:schedule', stop_id := '001')").fetchone() == ("001",)
    for source in ["/etc/passwd", "http://127.0.0.1/feed.zip", "http://169.254.169.254/"]:
        try:
            con.execute("SELECT count(*) FROM gtfs.main.stops(?)", [source]).fetchone()
        except duckdb.Error as error:
            assert "operator-approved" in str(error)
        else:
            raise AssertionError("HTTP worker accepted an unrestricted source")
    con.close()
    print("Docker: health, stock DuckDB schedule/realtime queries, and source restrictions passed")
finally:
    subprocess.run(["docker", "stop", container], check=True, stdout=subprocess.DEVNULL)
