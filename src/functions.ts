import { batchFromColumns, defineTableFunction, utf8 } from "@query-farm/vgi";
import { BATCH_SIZE, big, type Column, columnsFromRows, outputSchema, SQL_TYPES, str } from "./data.ts";
import { loadFeed, resolveSource } from "./http.ts";
import { docs } from "./meta.ts";
import { REALTIME_COLUMNS, realtimeBatches } from "./realtime.ts";
import { snapshotStore } from "./snapshots.ts";
import { archiveFiles, STATIC_COLUMNS, scheduleRows, staticBatches } from "./static.ts";

const TABLE_GUIDANCE: Record<string, string> = {
  agency:
    "Agency timezone defines schedule service days. Join agency_id to routes where supplied. The catalog name gtfs is unrelated to agency_id.",
  stops:
    "Stops include stations and platforms. parent_station links a platform to a station; join stop_id to stop_times within the same dataset.",
  routes:
    "Join route_id to trips within the same source dataset. route_type uses GTFS codes (1=subway, 2=rail, 3=bus). Express variants such as 6X have distinct IDs.",
  trips:
    "trip_short_name is the passenger train number; trip_headsign is the destination. Join route_id to routes, trip_id to stop_times, and service_id to calendar/calendar_dates, always within the same source dataset. direction_id is 0 or 1, not a universal compass direction.",
  stop_times:
    "Scheduled arrival_time and departure_time are service-day HH:MM:SS strings that may exceed 24:00:00. Order a trip by stop_sequence. For overnight times, add the parsed hours, minutes and seconds as intervals to the service date; include calendar exceptions for that service day. Filter trip_id or stop_id before scanning large feeds to reduce snapshot storage; SQL LIMIT does not reduce the download. Join trip_id to trips or stop_id to stops within the same source dataset.",
  calendar:
    "Each service_id has weekday flags (1=operates, 0=does not), with inclusive start_date/end_date in YYYYMMDD. Join service_id to trips and apply calendar_dates exceptions. An absent optional calendar.txt returns zero rows, including in sample:schedule, whose service is defined only by calendar_dates. Zero weekly calendars does not mean no service.",
  calendar_dates:
    "date is YYYYMMDD; exception_type 1 adds service, 2 removes it. Join service_id to trips within the same source dataset. These exceptions supplement calendar and may define all service when calendar.txt is absent.",
  trip_updates:
    "One row per trip update, including cancellations with no stop predictions. Match trip_id to the same schedule dataset and service date. delay is nullable signed seconds; zero is distinct from unknown.",
  arrivals:
    "One row per predicted stop update. arrival_time/departure_time are nullable `BIGINT` Unix seconds; convert with to_timestamp(). Delay-only updates do not imply timestamps. Keep skipped and NO_DATA stops visible; arrival_delay zero is a reported on-time prediction, not a default. Resolve station platforms via stops.parent_station, filter start_date for the service day, compare feed_timestamp with the evaluation time, and use stop_times.pickup_type for boarding eligibility.",
  vehicles:
    "One row per vehicle report. Coordinates, timestamp and occupancy can be absent. A missing position remains NULL. Match trip_id or route_id only within the corresponding dataset.",
  alerts:
    "One row per alert, including future notices. header_text and description_text prefer English; JSON columns preserve every translation, active period and informed selector. Raw alerts do not filter by time or summarize status; apply the active periods and affected selectors for commuter questions. In active_periods_json, start is inclusive and end exclusive; absent bounds are open and an empty array means active while published. In informed_entities_json, camelCase selector fields are ANDed and selectors are ORed. Include station/platform and agency-wide scope; a route-plus-stop selector must match both.",
  shapes:
    "Ordered points for a route shape; shape_dist_traveled uses the feed's own distance units. Join shape_id to trips, order by shape_pt_sequence.",
  frequencies:
    "Headways for trip templates; start_time/end_time are service-day strings. exact_times distinguishes fixed departures from approximate frequency service. These are schedules, not live predictions.",
  transfers:
    "Transfer rules between stops, routes or trips. min_transfer_time is seconds. Select the most specific applicable rule: both trips, trip plus route, one trip, both routes, one route, then stops only. This reader returns raw rules without applying that precedence. See https://gtfs.org/documentation/schedule/reference/#transferstxt. A permitted transfer does not guarantee a connection; this function is not a journey planner.",
  feed_info:
    "Publisher, language, validity dates and version for the schedule archive. Dates are YYYYMMDD. This describes a schedule release, not live feed freshness.",
  files:
    "List archive members without inflating their contents. Sizes are bytes. Use this to find optional GTFS files before reading them.",
  schedule_rows:
    "Read a chosen root-level .txt member with row_number and row_json. Each original CSV field remains text, including empty strings. Use this for extra fields and GTFS extensions not covered by typed readers.",
};

export const EXTRA_COLUMNS: Record<string, Column[]> = {
  files: [
    str("filename", "ZIP member name."),
    big("compressed_bytes", "Compressed size in bytes."),
    big("uncompressed_bytes", "Declared uncompressed size in bytes."),
  ],
  schedule_rows: [
    big("row_number", "One-based CSV data row number, excluding the header."),
    str("row_json", "JSON object of every CSV column as text, including empty strings."),
  ],
};
const FILTERS: Record<string, string[]> = {
  stops: ["stop_id"],
  routes: ["route_id"],
  trips: ["route_id", "trip_id"],
  stop_times: ["trip_id", "stop_id"],
  shapes: ["shape_id"],
  frequencies: ["trip_id"],
  trip_updates: ["route_id", "trip_id"],
  arrivals: ["route_id", "trip_id", "stop_id"],
  vehicles: ["route_id", "trip_id"],
};
export const SAMPLE_COUNTS: Record<string, number> = {
  agencies: 1,
  stops: 2,
  routes: 1,
  trips: 2,
  stop_times: 3,
  calendar: 0,
  calendar_dates: 2,
  shapes: 2,
  frequencies: 1,
  transfers: 1,
  feed_info: 1,
  trip_updates: 2,
  arrivals: 3,
  vehicles: 2,
  alerts: 1,
  files: 11,
  schedule_rows: 1,
};
interface Args {
  source: string;
  filename?: string;
  [key: string]: string | undefined;
}
interface Cursor {
  snapshot: string;
  next: number;
  count: number;
}

export function dataFunction(table: string) {
  const realtime = Object.hasOwn(REALTIME_COLUMNS, table);
  const columns = (realtime ? REALTIME_COLUMNS[table] : STATIC_COLUMNS[table]) ?? EXTRA_COLUMNS[table];
  if (!columns) throw new Error("Unknown GTFS function");
  const name = table === "agency" ? "agencies" : table;
  const filters = FILTERS[table] ?? [];
  const raw = table === "schedule_rows";
  const sample = realtime ? "sample:realtime" : "sample:schedule";
  const args = `'${sample}'${raw ? ", 'fare_products.txt'" : ""}`;
  const call = `gtfs.main.${name}(${args})`;
  const countSql = `SELECT count(*) AS rows FROM ${call}`;
  const description =
    table === "files"
      ? "Inspect the members and sizes of a GTFS schedule archive"
      : raw
        ? "Read every column of an additional GTFS CSV file as text-valued JSON records"
        : `Read ${table.replaceAll("_", " ")} from ${realtime ? "a GTFS-Realtime protobuf snapshot" : "a GTFS schedule ZIP archive"}`;
  return defineTableFunction<Args, Cursor>({
    name,
    description,
    args: {
      source: utf8(),
      ...(raw ? { filename: utf8() } : {}),
      ...Object.fromEntries(filters.map((f) => [f, utf8()])),
    },
    argDefaults: Object.fromEntries(filters.map((f) => [f, ""])),
    argDocs: {
      source:
        "Required HTTP(S) feed URL, local file, @configured-name, or exact bundled sample name: sample:schedule, sample:realtime, sample:commuter-schedule, sample:commuter-realtime, sample:commuter-stale or sample:commuter-empty. These are different fixtures; use the requested name.",
      ...(raw ? { filename: "Root-level .txt member name from files(source), for example fare_products.txt." } : {}),
      ...Object.fromEntries(
        filters.map((f) => [f, `Exact ${f} filter before snapshot storage; empty selects all rows.`]),
      ),
    },
    onBind: (params) => {
      const supplied = params.bindCall.arguments;
      if (
        supplied.positional.some((v) => v === null) ||
        [...supplied.named.values()].some((v) => v === null) ||
        typeof params.args.source !== "string" ||
        filters.some((f) => typeof params.args[f] !== "string") ||
        (raw && typeof params.args.filename !== "string")
      )
        throw new Error("GTFS arguments cannot be NULL");
      const source = resolveSource(params.args.source);
      if (raw && !/^[A-Za-z0-9_-]+\.txt$/.test(params.args.filename ?? ""))
        throw new Error("filename must be a root-level GTFS .txt member");
      return {
        outputSchema: outputSchema(columns),
        ...(!params.resolvedSecretsProvided && /^https?:/.test(source) ? { lookupSecretTypes: ["gtfs_http"] } : {}),
      };
    },
    initialState: () => ({ snapshot: crypto.randomUUID(), next: 0, count: -1 }),
    process: async (params, state, out) => {
      const store = snapshotStore(params.storage);
      const owner = Buffer.from(params.initResponse.execution_id).toString("hex");
      try {
        if (state.count === -1) {
          // Fetch before allocating snapshot storage; retries never persist credentials or source URLs.
          const bytes = await loadFeed(params.args.source, params.secrets);
          await store.create(state.snapshot, owner);
          const selected = Object.fromEntries(filters.map((f) => [f, params.args[f] ?? ""]));
          const batches =
            table === "files"
              ? (async function* () {
                  const files = archiveFiles(bytes);
                  for (let i = 0; i < files.length; i += BATCH_SIZE) yield files.slice(i, i + BATCH_SIZE);
                })()
              : raw
                ? scheduleRows(bytes, params.args.filename ?? "")
                : realtime
                  ? realtimeBatches(bytes, table, selected)
                  : staticBatches(bytes, table, selected);
          state.count = 0;
          for await (const rows of batches)
            if (rows.length) await store.append(state.snapshot, owner, state.count++, rows);
        }
        if (state.next >= state.count) {
          await store.remove(state.snapshot, owner);
          out.finish();
          return;
        }
        const rows = await store.read(state.snapshot, owner, state.next);
        out.emit(batchFromColumns(columnsFromRows(rows, columns), params.outputSchema));
        state.next++;
      } catch (error) {
        await store.remove(state.snapshot, owner);
        throw error;
      }
    },
    tags: {
      ...docs(
        `${name.replaceAll("_", " ")} reader`,
        realtime ? "realtime" : Object.hasOwn(EXTRA_COLUMNS, table) ? "inspection" : "schedule",
        `${description}. This is a table function; inspect it with describe_function. Call gtfs.main.${name}(source${raw ? ", filename" : ""})${filters.length ? ` with optional named filters ${filters.map((f) => `${f} := ''`).join(", ")} (empty means all rows)` : ""}. ` +
          `Use '${sample}' for a bundled synthetic example. ` +
          (realtime
            ? "This reader requires protobuf: commuter sources are sample:commuter-realtime, sample:commuter-stale and sample:commuter-empty. Schedule ZIPs are invalid here. "
            : "This reader requires a schedule ZIP. sample:commuter-schedule supplies commuter scenarios; optional shapes, frequencies, transfers and feed_info are absent there. Realtime sources are invalid here. ") +
          "Trusted local sources may be HTTP(S) URLs or files. HTTP/Orchard sources must be an operator-approved @name or an exact bundled sample name. HTTP credentials use a gtfs_http secret scoped to an exact origin. NULL arguments are rejected. " +
          `${TABLE_GUIDANCE[table]} ` +
          "Missing values stay NULL; IDs remain text. Join only matching datasets and service dates. Each call fetches an independent snapshot. " +
          (realtime ? "Use feed_timestamp to assess live data age. " : "") +
          "Output columns: " +
          columns.map((c) => `\`${c.name}\` (\`${SQL_TYPES[c.kind]}\`): ${c.description}`).join(" "),
        ["gtfs", "transit", table, realtime ? "realtime" : "schedule"],
      ),
      "vgi.result_columns_schema": JSON.stringify(
        columns.map((c) => ({ name: c.name, type: SQL_TYPES[c.kind], description: c.description, nullable: true })),
      ),
      "vgi.executable_examples": JSON.stringify([
        {
          description:
            table === "calendar"
              ? "Count optional weekly calendars; zero demonstrates date-only service via calendar_dates"
              : "Count the bundled synthetic sample",
          sql: countSql,
          expected_result: [[SAMPLE_COUNTS[name]]],
        },
      ]),
    },
    examples: [
      {
        description:
          table === "calendar"
            ? "Count optional weekly calendars; zero demonstrates date-only service via calendar_dates"
            : "Count the bundled synthetic sample",
        sql: countSql,
      },
      {
        description:
          table === "calendar"
            ? "Count optional calendars; the synthetic feed intentionally uses calendar_dates"
            : "Inspect selected columns from the synthetic sample",
        sql:
          table === "calendar"
            ? countSql
            : `SELECT ${columns
                .slice(0, 3)
                .map((c) => c.name)
                .join(", ")} FROM ${call} ORDER BY 1 LIMIT 20`,
      },
    ],
  });
}
