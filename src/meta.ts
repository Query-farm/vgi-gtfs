import { field, type VgiDataType, type VgiField } from "@query-farm/vgi";
export const VERSION = "0.1.0";
export const SOURCE_URL = process.env.GTFS_SOURCE_URL ?? "https://github.com/Query-farm/vgi-gtfs";
export const CATEGORIES = [
  {
    name: "schedule",
    title: "GTFS schedules",
    description: "Typed schedules, shape geometry, service calendars and transfers.",
  },
  {
    name: "realtime",
    title: "Live feed snapshots",
    description: "Predictions, vehicle positions, trip updates and service alerts.",
  },
  { name: "inspection", title: "Feed inspection", description: "Archive members and additional CSV fields." },
];
export function column(name: string, type: VgiDataType, comment: string, nullable = true): VgiField {
  return field(name, type, nullable, new Map([["comment", comment]]));
}
export function docs(title: string, category: string, description: string, keywords: string[]): Record<string, string> {
  return {
    "vgi.title": title,
    "vgi.category": category,
    "vgi.doc_llm": description,
    "vgi.doc_md": `## ${title}\n\n${description}`,
    "vgi.keywords": JSON.stringify(keywords),
  };
}
export const SEMANTICS =
  "Read any compatible GTFS feed from an HTTP(S) URL, a worker-local file, or an operator-configured @name. " +
  "sample:schedule and sample:realtime are bundled synthetic examples, never live data. " +
  "Every scan reads a fresh immutable snapshot. Sources are required; NULL arguments are rejected. " +
  "IDs remain text, missing values remain NULL, and schedule times remain service-day strings supporting hours beyond 23. " +
  "Realtime times are Unix seconds UTC; convert with to_timestamp(). Join IDs only within matching schedule datasets and service dates. " +
  "Standard FULL_DATASET protobuf snapshots are supported; differential feeds require an external stateful merger. " +
  "Typed functions expose selected standard columns; schedule_rows preserves extra CSV columns. No route planning or automatic schedule reconciliation. " +
  "HTTP serving defaults to operator-approved @names; Orchard hosted mode always enforces this. " +
  "Without GTFS_FEEDS_JSON, approved public schedule names are @mta-subway, @metro-north and @lirr; append -realtime for their train updates (the subway realtime default covers lines 1 through 7). Operator configuration replaces this list. " +
  "Downloads are limited to 128 MiB, selected uncompressed members to 512 MiB, and snapshot payloads to 256 MiB (aggregate locally, per snapshot with shared storage). " +
  "Snapshots expire after ten minutes and completed/failed scans delete their payloads. Local abandoned snapshots are swept within thirty seconds of expiry while running. With Orchard shared storage, later queries reclaim fully expired ten-minute buckets; inactive attaches follow the storage service expiry policy.";
export const CATALOG_DOC_LLM = `Generic GTFS schedule and GTFS-Realtime readers for transit analysis in DuckDB. ${SEMANTICS}`;
