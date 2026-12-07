import { Database } from "bun:sqlite";
import { afterAll, describe, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Arguments, VgiClient } from "@query-farm/vgi";
import { subprocessConnect } from "@query-farm/vgi-rpc";
import { strToU8, zipSync } from "fflate";
import { columnsFromRows } from "../src/data.ts";
import { authHeaders, loadFeed, requestBytes, resolveSource, retryDelay } from "../src/http.ts";
import { decodeRealtime, REALTIME_COLUMNS, realtimeRows } from "../src/realtime.ts";
import { SnapshotStore } from "../src/snapshots.ts";
import { extractMember, scheduleRows, staticBatches } from "../src/static.ts";
import { encodeRealtime, fixtureServer, realtimeFixture, scheduleFixture } from "./fixtures.ts";

const mock = fixtureServer();
afterAll(() => mock.server.stop(true));
async function collect<T>(source: AsyncIterable<T[]>): Promise<T[]> {
  const rows: T[] = [];
  for await (const batch of source) rows.push(...batch);
  return rows;
}
test("CSV: quoted commas/newlines, BOM, leading zero IDs, blanks, numeric types", async () => {
  const rows = await collect(staticBatches(scheduleFixture(), "stops"));
  expect(rows[0]).toMatchObject({
    stop_id: "001",
    stop_name: "Grand Central, Main",
    stop_lat: 40.75,
    parent_station: null,
  });
  expect(rows[1]).toMatchObject({ stop_id: "002", stop_name: "Newark\nPenn", stop_lat: null, stop_lon: null });
});
test("schedule batches, times after midnight, exact filters, missing optional calendar", async () => {
  const sizes: number[] = [];
  for await (const rows of staticBatches(scheduleFixture(), "stop_times")) {
    sizes.push(rows.length);
    expect(rows[0]?.arrival_time).toBe("25:10:00");
  }
  expect(sizes).toEqual([2048, 2048, 909]);
  expect(await collect(staticBatches(scheduleFixture(), "stop_times", { trip_id: "missing" }))).toEqual([]);
  expect(await collect(staticBatches(scheduleFixture(), "calendar"))).toEqual([]);
  expect(() => extractMember(zipSync({}), "stops")).toThrow(/missing stops/);
});
test("malformed archives and CSV fail explicitly", async () => {
  expect(() => extractMember(strToU8("<html>login</html>"), "stops")).toThrow(/ZIP/);
  const badHeader = zipSync({ "stops.txt": strToU8("foo,bar\na,b\n") });
  await expect(collect(staticBatches(badHeader, "stops"))).rejects.toThrow(/Invalid GTFS CSV/);
  const badNumber = zipSync({ "stops.txt": strToU8("stop_id,stop_name,stop_lat\n1,Test,NaN\n") });
  await expect(collect(staticBatches(badNumber, "stops"))).rejects.toThrow(/Invalid GTFS CSV/);
});
test("protobuf absence is NULL, known zero survives, cancellations survive, delays stay distinct", () => {
  const feed = decodeRealtime(realtimeFixture());
  const arrivals = [...realtimeRows(feed, "arrivals")];
  expect(arrivals[0]).toMatchObject({
    trip_id: "0007",
    direction_id: 0,
    arrival_time: "1796580060",
    departure_time: null,
    arrival_delay: 0,
    departure_delay: -30,
  });
  expect(arrivals[1]).toMatchObject({ arrival_time: null, arrival_delay: null, stop_relationship: "SKIPPED" });
  expect([...realtimeRows(feed, "trip_updates")][1]).toMatchObject({
    trip_id: "0008",
    trip_relationship: "CANCELED",
    stop_update_count: 0,
    delay: null,
  });
  expect([...realtimeRows(feed, "vehicles")][1]).toMatchObject({
    latitude: null,
    longitude: null,
    current_status: null,
  });
  const columns = columnsFromRows(arrivals, REALTIME_COLUMNS.arrivals ?? []);
  expect(columns.arrival_time).toEqual([1796580060n, null, null]);
});
test("alerts keep every translation, selector, and active period", () => {
  const alert = [...realtimeRows(decodeRealtime(realtimeFixture()), "alerts")][0];
  expect(alert?.header_text).toBe("Track work");
  expect(JSON.parse(String(alert?.informed_entities_json))).toHaveLength(2);
  expect(JSON.parse(String(alert?.active_periods_json))).toHaveLength(2);
  expect(String(alert?.translations_json)).toContain("Retrasos");
});
test("invalid/differential protobuf fails; empty feed returns zero rows", () => {
  expect(() => decodeRealtime(strToU8('{"errorMessage":"Invalid token"}'))).toThrow(/Invalid GTFS-Realtime/);
  expect(() =>
    decodeRealtime(encodeRealtime({ header: { gtfsRealtimeVersion: "2.0", incrementality: "DIFFERENTIAL" } })),
  ).toThrow(/Differential/);
  expect([
    ...realtimeRows(decodeRealtime(encodeRealtime({ header: { gtfsRealtimeVersion: "2.0" } })), "arrivals"),
  ]).toEqual([]);
});
test("timeouts/retries redact response bodies and Retry-After supports both forms", async () => {
  await expect(requestBytes(`${mock.url}/bad`)).rejects.toThrow("Feed HTTP 403");
  try {
    await requestBytes(`${mock.url}/bad`);
  } catch (err) {
    expect(String(err)).not.toContain("secret-token");
  }
  const waits: number[] = [];
  expect(
    (
      await requestBytes(`${mock.url}/retry.zip`, undefined, async (ms) => {
        waits.push(ms);
      })
    ).length,
  ).toBeGreaterThan(0);
  expect(waits).toEqual([0]);
  expect(retryDelay("2", 0)).toBe(2000);
  expect(retryDelay("Sun, 06 Dec 2026 12:00:00 GMT", 0, Date.UTC(2026, 11, 6, 11, 59, 58))).toBe(2000);
  await expect(requestBytes(`${mock.url}/redirect`, undefined, async () => {})).rejects.toThrow(/redirect/);
});

test("generic CSV preserves additional columns and empty strings", async () => {
  const rows = await collect(scheduleRows(scheduleFixture(), "fare_products.txt"));
  expect(JSON.parse(String(rows[0]?.row_json))).toEqual({
    fare_product_id: "F1",
    fare_product_name: "One ride",
    amount: "2.50",
    currency: "USD",
  });
  await expect(collect(scheduleRows(scheduleFixture(), "../stops.txt"))).rejects.toThrow(/root-level/);
  expect(await collect(staticBatches(scheduleFixture(), "shapes"))).toHaveLength(2);
});

test("hosted policy rejects direct URLs and local paths, permits only configured HTTP feeds and samples", () => {
  const saved = { ...process.env };
  process.env.VGI_ORCHARD_HOSTED = "1";
  process.env.GTFS_RESTRICT_SOURCES = "0";
  process.env.GTFS_FEEDS_JSON = JSON.stringify({ schedule: `${mock.url}/data.zip`, unsafe: "/etc/passwd" });
  try {
    for (const source of [
      "/etc/passwd",
      "file:///etc/passwd",
      "http://127.0.0.1/data.zip",
      "http://169.254.169.254/",
      "https://example.org/feed.zip",
    ])
      expect(() => resolveSource(source)).toThrow(/operator-approved/);
    expect(resolveSource("@schedule")).toBe(`${mock.url}/data.zip`);
    expect(() => resolveSource("@unsafe")).toThrow(/HTTP/);
    expect(() => resolveSource("@unknown")).toThrow(/Unknown/);
    expect(resolveSource("sample:schedule")).toBe("sample:schedule");
  } finally {
    for (const key of ["VGI_ORCHARD_HOSTED", "GTFS_RESTRICT_SOURCES", "GTFS_FEEDS_JSON"])
      if (saved[key] === undefined) delete process.env[key];
      else process.env[key] = saved[key];
  }
});

test("credentials stay origin scoped, secrets override environment, error bodies and redirects stay private", async () => {
  const saved = { ...process.env };
  process.env.GTFS_HTTP_ORIGIN = mock.url;
  process.env.GTFS_HTTP_BEARER_TOKEN = "from-env";
  const secrets = {
    s: {
      type: "gtfs_http",
      origin: mock.url,
      bearer_token: "from-secret",
      api_key: "key",
      api_key_header: "X-Test-Key",
    },
  };
  try {
    expect(authHeaders(`${mock.url}/data.pb`, secrets)).toEqual({
      Authorization: "Bearer from-secret",
      "X-Test-Key": "key",
    });
    expect(authHeaders("https://different.example.org/data.pb", secrets)).toEqual({});
    expect(authHeaders(`${mock.url}/data.pb`, {})).toEqual({ Authorization: "Bearer from-env" });
    await loadFeed(`${mock.url}/data.pb`, secrets);
    expect(mock.requests.at(-1)?.authorization).toBe("Bearer from-secret");
    expect(mock.requests.at(-1)?.apiKey).toBe("key");
    expect(() => authHeaders(mock.url, { s: { ...secrets.s, api_key_header: "Host" } })).toThrow(/header name/);
  } finally {
    for (const key of ["GTFS_HTTP_ORIGIN", "GTFS_HTTP_BEARER_TOKEN"])
      if (saved[key] === undefined) delete process.env[key];
      else process.env[key] = saved[key];
  }
});

test("snapshot owner isolation, capacity, removal and expiry work across process connections", () => {
  const dir = mkdtempSync(join(tmpdir(), "gtfs-store-test-"));
  let now = 0;
  const a = new SnapshotStore(join(dir, "test.sqlite"), 100, 100, () => now);
  const b = new SnapshotStore(join(dir, "test.sqlite"), 100, 100, () => now);
  try {
    a.create("first", "owner");
    a.append("first", "owner", 0, [{ id: "001" }]);
    expect(b.read("first", "owner", 0)).toEqual([{ id: "001" }]);
    expect(() => b.read("first", "other", 0)).toThrow(/unavailable/);
    b.remove("first", "other");
    expect(a.read("first", "owner", 0)).toHaveLength(1);
    expect(() => a.append("first", "owner", 1, [{ data: "x".repeat(100) }])).toThrow(/storage limit/);
    b.remove("first", "owner");
    expect(() => a.read("first", "owner", 0)).toThrow();
    a.create("abandoned", "owner");
    a.append("abandoned", "owner", 0, [{ x: 1 }]);
    now = 101;
    b.sweep();
    expect(b.db.query("SELECT count(*) AS n FROM batches").get()).toEqual({ n: 0 });
    expect(b.db.query("SELECT count(*) AS n FROM snapshots").get()).toEqual({ n: 0 });
  } finally {
    a.close();
    b.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

describe("real worker transport and storage cleanup", () => {
  const dir = mkdtempSync(join(tmpdir(), "gtfs-worker-test-"));
  const path = join(dir, "snapshots.sqlite");
  const client = new VgiClient(
    subprocessConnect([process.execPath, "run", join(import.meta.dir, "../src/worker.ts")], {
      env: { GTFS_SNAPSHOT_DB: path },
    }),
  );
  const table = (name: string, args: unknown[], named: Record<string, unknown> = {}) =>
    collect(
      client.tableFunctionRows({
        functionName: name,
        arguments: new Arguments(args, new Map(Object.entries(named))),
        int64: "bigint",
      }),
    );
  afterAll(() => {
    client.close();
    rmSync(dir, { recursive: true, force: true });
  });
  test("schedule and realtime batches are complete and do not retain successful scans", async () => {
    for (let i = 0; i < 3; i++) {
      const rows = await table("stop_times", [`${mock.url}/data.zip`]);
      expect(rows).toHaveLength(5005);
      expect(rows.at(-1)?.stop_sequence).toBe(5005);
    }
    const rows = await table("arrivals", [`${mock.url}/large.pb`]);
    expect(rows).toHaveLength(5005);
    expect(rows[0]?.arrival_time).toBe(1796580060n);
    expect(await table("arrivals", [`${mock.url}/empty.pb`])).toEqual([]);
    expect(await table("stops", [`${mock.url}/data.zip`], { stop_id: "missing" })).toEqual([]);
    const db = new Database(path, { readonly: true });
    try {
      expect(db.query("SELECT count(*) AS n FROM batches").get()).toEqual({ n: 0 });
    } finally {
      db.close();
    }
  });
  test("a parse failure after a staged batch rolls back the entire snapshot", async () => {
    await expect(table("stop_times", [`${mock.url}/malformed.zip`])).rejects.toThrow(/CSV/);
    const db = new Database(path, { readonly: true });
    try {
      expect(db.query("SELECT count(*) AS n FROM snapshots").get()).toEqual({ n: 0 });
    } finally {
      db.close();
    }
  });
  test("NULL, empty sources, incompatible formats, and invalid schemes fail", async () => {
    for (const source of [null, "", "ftp://example.org/feed", `${mock.url}/html`])
      await expect(table("stops", [source])).rejects.toThrow();
    await expect(table("arrivals", [`${mock.url}/data.zip`])).rejects.toThrow(/protobuf/);
    await expect(table("stops", ["sample:schedule"], { stop_id: null })).rejects.toThrow();
  });
});

test("numeric values outside the SQL schema fail instead of wrapping or becoming NaN", () => {
  expect(() => columnsFromRows([{ arrival_time: "18446744073709551615" }], REALTIME_COLUMNS.arrivals ?? [])).toThrow(
    /BIGINT/,
  );
  expect(() => columnsFromRows([{ stop_sequence: 4294967295 }], REALTIME_COLUMNS.arrivals ?? [])).toThrow(/INTEGER/);
  expect(() => columnsFromRows([{ latitude: NaN }], REALTIME_COLUMNS.vehicles ?? [])).toThrow(/floating-point/);
  expect(() => decodeRealtime(encodeRealtime({ header: { gtfsRealtimeVersion: "2.0", incrementality: 2 } }))).toThrow(
    /incrementality/,
  );
});
