import { batchFromColumns, defineTableFunction, utf8 } from "@query-farm/vgi";
import { BATCH_SIZE, big, type Column, columnsFromRows, outputSchema, SQL_TYPES, str } from "./data.ts";
import { loadFeed, resolveSource } from "./http.ts";
import { docs, SEMANTICS } from "./meta.ts";
import { REALTIME_COLUMNS, realtimeBatches } from "./realtime.ts";
import { snapshotStore } from "./snapshots.ts";
import { archiveFiles, STATIC_COLUMNS, scheduleRows, staticBatches } from "./static.ts";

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
        "Required HTTP(S) feed URL, local file, @configured-name, or explicit sample:schedule/sample:realtime demonstration.",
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
        `${description}. Call gtfs.main.${name}(source${raw ? ", filename" : ""})${filters.length ? ` with optional ${filters.join(", ")} filters` : ""}. ${SEMANTICS}`,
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
