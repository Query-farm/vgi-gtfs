import { CATALOG } from "./catalog.ts";
import { serve } from "./cli.ts";
import { CATALOG_DOC_LLM, SOURCE_URL, VERSION } from "./meta.ts";

if (import.meta.main) {
  if (process.argv.includes("--http")) process.env.GTFS_RESTRICT_SOURCES ??= "1";
  serve(CATALOG, { version: VERSION, doc: CATALOG_DOC_LLM, ...(SOURCE_URL ? { repositoryUrl: SOURCE_URL } : {}) });
}
