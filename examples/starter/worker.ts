/**
 * The worker entry point.
 *
 *   bin/vgi-gtfs-worker                      # stdio: what DuckDB launches by default
 *   bin/vgi-gtfs-worker --http --port 8000   # HTTP: for Docker / hosted deploys
 *   bin/vgi-gtfs-worker --help
 *
 * Attach it from DuckDB:
 *
 *   ATTACH 'gtfs' (TYPE vgi, LOCATION '/abs/path/to/bin/vgi-gtfs-worker');
 */

import { serve } from "../../src/cli.ts";
import { CATALOG } from "./catalog.ts";
import { CATALOG_DOC_LLM, SOURCE_URL, VERSION } from "./meta.ts";

if (import.meta.main) {
  serve(CATALOG, { version: VERSION, doc: CATALOG_DOC_LLM, repositoryUrl: SOURCE_URL });
}
