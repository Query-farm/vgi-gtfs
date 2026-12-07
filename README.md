# GTFS VGI worker

A standalone TypeScript worker that exposes GTFS schedule ZIP archives and GTFS-Realtime protobuf feeds as SQL relations. It lives independently of the MTA, Metro-North, and NJ Transit workers and has no dependencies on them.

Feed data comes from the URL or local file passed to each function. HTTP sources are fetched anew for each scan. Explicit `sample:schedule` and `sample:realtime` sources contain bundled synthetic data for examples and offline tests.

## Run and query

Requires Bun 1.3+; development checks also use `make` and `uv`.

```sh
cd ~/Development/vgi-gtfs
make build
```

Tested with stock DuckDB 2.0.1 and its signed Query Farm VGI extension:

```sql
CREATE EXTENSION REPOSITORY IF NOT EXISTS query.farm;
INSTALL AND LOAD vgi FROM query.farm;
ATTACH 'gtfs' (
  TYPE vgi,
  LOCATION '/Users/rusty/Development/vgi-gtfs/bin/vgi-gtfs-worker'
);

-- Self-contained demonstration: 001 | Grand Central, Main | 40.75
SELECT stop_id, stop_name, stop_lat
FROM gtfs.main.stops('sample:schedule', stop_id := '001');

-- Real public schedule feed, fetched when this query runs.
SELECT count(*) AS stops
FROM gtfs.main.stops('https://rrgtfsfeeds.s3.amazonaws.com/gtfs_subway.zip');

-- Real public GTFS-Realtime protobuf feed.
SELECT trip_id, stop_id, to_timestamp(arrival_time) AS predicted_arrival
FROM gtfs.main.arrivals(
  'https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/nyct%2Fgtfs'
)
WHERE arrival_time IS NOT NULL
ORDER BY arrival_time LIMIT 20;

-- Local paths refer to the worker's filesystem.
SELECT trip_id, stop_id, arrival_time
FROM gtfs.main.stop_times('/absolute/path/schedule.zip', trip_id := '0007');
```

## Functions

Every function takes a required `source` string. NULL and empty sources fail. Filters are optional named arguments; an empty filter selects all rows. Filter values match exactly and run before snapshot storage.

| Function | Data | Filters |
|---|---|---|
| `agencies(source)` | Names, websites, timezones | — |
| `stops(source)` | Stops, stations, coordinates, accessibility | `stop_id` |
| `routes(source)` | Route names, types, colors | `route_id` |
| `trips(source)` | Trips, service IDs, directions, shape IDs | `route_id`, `trip_id` |
| `stop_times(source)` | Scheduled stop sequence and service-day times | `trip_id`, `stop_id` |
| `calendar(source)` | Weekly service calendars | — |
| `calendar_dates(source)` | Service additions and removals | — |
| `shapes(source)` | Ordered shape points and distances | `shape_id` |
| `frequencies(source)` | Headways and frequency intervals | `trip_id` |
| `transfers(source)` | Transfer rules and minimum transfer times | — |
| `feed_info(source)` | Publisher, language, validity and version | — |
| `trip_updates(source)` | Realtime trip descriptors, delays, cancellations | `route_id`, `trip_id` |
| `arrivals(source)` | Realtime stop predictions and relationships | `route_id`, `trip_id`, `stop_id` |
| `vehicles(source)` | Vehicle positions, status and occupancy | `route_id`, `trip_id` |
| `alerts(source)` | Alerts, all translations, selectors and active periods | — |
| `files(source)` | ZIP member names and declared sizes | — |
| `schedule_rows(source, filename)` | Every CSV field in a root-level `.txt` member as text-valued JSON | — |

Typed tables expose selected standard fields. Use `schedule_rows` for additional fields, fares, pathways, translations, and other CSV extensions:

```sql
SELECT row_number, json_extract_string(row_json, '$.amount') AS amount
FROM gtfs.main.schedule_rows('sample:schedule', 'fare_products.txt');
```

The generic CSV reader preserves empty strings and original field text. Typed readers map absent/blank values to NULL. IDs remain strings, including leading zeros. Schedule times such as `25:10:00` remain strings; interpret them with the agency timezone, service date and calendars. Realtime timestamps are Unix seconds UTC. Unknown predictions remain NULL, distinct from a zero delay. Canceled trips remain in `trip_updates` even with no stop predictions.

Join records only within matching schedule datasets and service dates. Separate queries fetch independent snapshots; materialize results if you need a stable view across several analytical queries. This worker does not merge schedule and realtime feeds or plan journeys.

## Sources and credentials

Local stdio/Unix execution accepts local files, `file:` URLs, HTTP(S) URLs, configured names, and bundled samples. Relative file paths resolve against the worker's current directory. Redirects are rejected.

With no configuration, approved public schedule sources are `@mta-subway`, `@metro-north`, and `@lirr`. Append `-realtime` for their train updates; `@mta-subway-realtime` covers lines 1 through 7. These are live agency feeds, fetched on each scan. Managed Orchard hosting uses this default list.

Replace the complete named-source list with an environment variable containing a JSON object (`{}` disables all named sources):

```sh
export GTFS_FEEDS_JSON='{"schedule":"https://rrgtfsfeeds.s3.amazonaws.com/gtfs_subway.zip","live":"https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/nyct%2Fgtfs"}'
bin/vgi-gtfs-worker --http --host 127.0.0.1 --port 8000
```

Then query `gtfs.main.stops('@schedule')` or `gtfs.main.arrivals('@live')`. HTTP serving defaults to `GTFS_RESTRICT_SOURCES=1`: only operator-configured HTTP(S) feeds and bundled samples are accepted. Direct URLs and local files fail. Trusted local development can explicitly set `GTFS_RESTRICT_SOURCES=0`; Orchard hosted mode (`VGI_ORCHARD_HOSTED=1`) always enforces restrictions. Operators must approve the configured destinations and control DNS/network egress. Configured names authorize exact URLs, not arbitrary paths on their origin.

For feeds requiring HTTP authentication, create an origin-scoped DuckDB secret:

```sql
CREATE SECRET feed_credentials (
  TYPE gtfs_http,
  ORIGIN 'https://feeds.example.org',
  BEARER_TOKEN 'your-token'
);
```

Alternatively use `API_KEY` and optional `API_KEY_HEADER` (default `X-API-Key`). A matching secret takes precedence over environment variables: `GTFS_HTTP_ORIGIN`, `GTFS_HTTP_BEARER_TOKEN`, `GTFS_HTTP_API_KEY`, and `GTFS_HTTP_API_KEY_HEADER`. The exact origin includes scheme, hostname, and port. Credentials are never sent to a different origin, followed across redirects, stored in cursors, or printed in upstream error messages. API keys in URL query strings should be supplied through an operator-managed configured URL so they need not appear in SQL. Provider-specific token acquisition and POST-based APIs belong in provider adapters.

## Runtime limits and snapshots

A scan downloads its input once, parses the selected data, stages rows, then emits Arrow batches of up to 2,048 rows. This provides a stable snapshot across HTTP continuation calls. Downloads are bounded at 128 MiB, the selected uncompressed ZIP member at 512 MiB, CSV records at 1 MiB, ZIP directory entries at 4,096, stored snapshot payloads at 256 MiB total, and concurrent snapshots at 128. Large feeds may reach these limits; each scan buffers its downloaded feed and selected member in memory. This is a bounded snapshot reader, not a constant-memory importer.

HTTP requests time out after 30 seconds and make at most three attempts for network failures, HTTP 429, and 5xx. Retry-After values over 30 seconds fail with a retry-later error. Response bodies and URLs are omitted from upstream errors.

Snapshots use a separate SQLite database at `$GTFS_SNAPSHOT_DB`, defaulting to a per-user directory under the operating system's temporary directory. They are scoped to the VGI execution ID. Completed and failed scans delete their payloads. Queries abandoned with LIMIT, cancellation, or process death expire ten minutes after snapshot creation; running processes sweep at most every 30 seconds and on storage operations. After a full shutdown, cleanup occurs on the next startup that opens storage. SQLite can retain allocated pages for reuse, so physical file size does not necessarily shrink after deletion.

With the default local backend, processes serving successive requests must share the snapshot SQLite database. When Orchard configures `VGI_WORKER_SHARED_STORAGE=cloudflare-do`, snapshots use the SDK shared backend and attach routing. This path was tested across two authenticated worker processes using a shared SDK SQLite backend; the deployed Cloudflare service was not contacted. Expired queries fail explicitly and must restart. HTTP deployment also needs TLS and authentication; the starter's Orchard Pass support is retained, and Orchard provisions deployments separately.

GTFS-Realtime input must be binary protobuf with FULL_DATASET semantics. Differential feeds are rejected. Custom protobuf extensions and newer fields absent from `gtfs-realtime-bindings` 3.0.0 are not exposed. Missing optional calendar, shapes, frequencies, transfers, and feed-info files yield zero rows. Parsing catches malformed input but is not a complete GTFS semantic validator.

Format references: [GTFS Schedule](https://gtfs.org/documentation/schedule/reference/) and [GTFS-Realtime](https://gtfs.org/documentation/realtime/reference/).

## Verification and packaging

```sh
make check          # formatting, strict TypeScript, unit/transport tests, SQL on all transports, metadata
make test-stock     # stock DuckDB 2.0.1 and post-query snapshot cleanup
make test-artifact  # compile; copy binary and fixtures outside the checkout; repeat stock checks
make test-live      # explicit live public MTA schedule and realtime SQL smoke test
make test-docker    # local image, HTTP health, real SQL and source restriction smoke test
```

`make check` uses Haybarn's 2.0.1rc3 SQLLogicTest runner over stdio, Unix launch and HTTP. Tests cover more than one batch, empty results, NULL versus zero, leading-zero IDs, after-midnight times, filters, malformed input, retries, origin-scoped credentials, source restrictions, snapshot expiry, owner isolation, limits, and success/failure cleanup. Tests use local fixture feeds. The original starter examples and their tests are retained under `examples/starter`.

Stock verification uses the bundled `ci/verify-worker.py` helper and requires no installed agent skill. Live URLs can be overridden using `GTFS_LIVE_SCHEDULE` and `GTFS_LIVE_REALTIME`; they must return ZIP and protobuf respectively.

```sh
bun build src/worker.ts --compile --outfile dist/vgi-gtfs-worker
docker build -t vgi-gtfs:local .
docker run --rm -p 127.0.0.1:8000:8000 -e GTFS_FEEDS_JSON vgi-gtfs:local
```

The project was initialized from `Query-farm/vgi-starter-typescript` template 1.4.1, commit `ef552bb3d0df47616d1fea140eb6a9efbd8af594`. The resolved VGI SDK is 0.52.1 (protocol 3.4.0); dependency locks are retained. Do not upgrade its minor protocol version independently of the engine.


## Support

Source and releases: [vgi-gtfs](https://github.com/Query-farm/vgi-gtfs). Report defects through [GitHub issues](https://github.com/Query-farm/vgi-gtfs/issues) with the worker version, query, and redacted diagnostics. Provider credentials and API access are managed by the provider. Maintenance is best effort; no response-time SLA is offered. For deployment and verification details, see [ORCHARD.md](ORCHARD.md).

## Commuter agent validation

Ten commuter questions supplement the feed-reader checks. They cover station/platform lookup, the next two boardable departures in the requested direction, cancellation, unknown and delay-only predictions, calendar exceptions, overnight service, active route/station/agency alerts, stale feeds, empty live feeds, and a train's scheduled stops. The data is fictional; these tests do not assert that any particular real agency trip is running.

The exact bundled sources are `sample:commuter-schedule`, `sample:commuter-realtime`, `sample:commuter-stale`, and `sample:commuter-empty`. They work in hosted mode without credentials and do not authorize any additional URLs or files. Regenerate them with `bun run test/write_commuter_samples.ts`. Source scenarios are in `tests/commuter_fixture.ts`; questions are public in `src/commuter_tasks.ts`, while reference SQL and expected results remain in private test files.

Run `make check test-stock` for deterministic unit and SQL checks, and `make lint-ai` for fresh LLM questions and documentation review (cached AI verdicts are disabled). The agent has up to 24 discovery/query steps and one attempt per question; graders compare results with private reference SQL, and every question must pass. `vgi-lint simulate bin/vgi-gtfs-worker --verify-references` checks the grader queries independently. Commuter SQL assertions also run on the isolated standalone artifact with `make test-artifact`.

These workers expose the data an LLM can query. They do not provide a transfer-routing engine, guarantee connections, infer live service from an empty feed, or establish current elevator accessibility from static stop fields. Synthetic IDs match deliberately; live schedule/realtime joins must use compatible datasets, identifiers and service dates.
