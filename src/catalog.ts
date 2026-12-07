import type { CatalogDescriptor, VgiFunction } from "@query-farm/vgi";
import { COMMUTER_GUIDE } from "./commuter_guide.ts";
import { COMMUTER_TASKS } from "./commuter_tasks.ts";
import { dataFunction, EXTRA_COLUMNS } from "./functions.ts";
import { HTTP_SECRET } from "./http.ts";
import { CATALOG_DOC_LLM, CATEGORIES, docs, SOURCE_URL } from "./meta.ts";
import { REALTIME_COLUMNS } from "./realtime.ts";
import { STATIC_COLUMNS } from "./static.ts";
export const FUNCTIONS: VgiFunction[] = [
  ...Object.keys(STATIC_COLUMNS),
  ...Object.keys(REALTIME_COLUMNS),
  ...Object.keys(EXTRA_COLUMNS),
].map(dataFunction);
const examples = FUNCTIONS.flatMap((f) => {
  f.meta.tags = { ...f.meta.tags, "vgi.example_queries": JSON.stringify(f.meta.examples ?? []) };
  return f.meta.examples ?? [];
});
const tags = docs("GTFS feeds", "", CATALOG_DOC_LLM + "\n\n" + COMMUTER_GUIDE, [
  "gtfs",
  "gtfs-realtime",
  "transit",
  "schedules",
  "protobuf",
]);
delete tags["vgi.category"];
tags["vgi.doc_md"] =
  `# GTFS\n\nRead transit schedules and live snapshots from feeds you supply.\n\n${CATALOG_DOC_LLM}\n\n${COMMUTER_GUIDE}\n\nFormats: [GTFS Schedule](https://gtfs.org/documentation/schedule/reference/) and [GTFS-Realtime](https://gtfs.org/documentation/realtime/reference/).`;
export const CATALOG: CatalogDescriptor = {
  name: "gtfs",
  comment: "Generic GTFS schedule archives and live protobuf snapshots exposed as typed SQL relations.",
  sourceUrl: SOURCE_URL || "https://gtfs.org/documentation/",
  tags: {
    ...tags,
    "vgi.subtitle": "Explore transit schedules, geometry, arrival predictions, vehicle positions and service alerts.",
    "vgi.license": "0BSD",
    "vgi.author": "GTFS worker contributors",
    "vgi.copyright": "Copyright 2026 GTFS worker contributors",
    "vgi.icon_url": "https://query.farm/media-kit/products/vgi/vgi-logo.png",
    ...(SOURCE_URL
      ? {
          "vgi.source_url": SOURCE_URL,
          "vgi.support_contact": `${SOURCE_URL}/issues`,
          "vgi.support_policy_url": `${SOURCE_URL}#support`,
        }
      : {}),
    "vgi.agent_test_tasks": JSON.stringify([
      ...FUNCTIONS.map((f) => ({
        name: f.meta.name,
        prompt: `Using the gtfs worker, count ${f.meta.name} rows in the bundled synthetic ${Object.hasOwn(REALTIME_COLUMNS, f.meta.name) ? "sample:realtime" : "sample:schedule"} feed${f.meta.name === "schedule_rows" ? ", selecting fare_products.txt" : ""}.`,
      })),
      ...COMMUTER_TASKS,
    ]),
  },
  secretTypes: [HTTP_SECRET],
  schemas: [
    {
      path: ["main"],
      comment: "Typed schedules, realtime snapshots, archive inspection and additional CSV fields.",
      functions: FUNCTIONS,
      tags: {
        ...tags,
        domain: "transportation",
        "vgi.categories": JSON.stringify(CATEGORIES),
        "vgi.example_queries": JSON.stringify(examples),
      },
    },
  ],
};
