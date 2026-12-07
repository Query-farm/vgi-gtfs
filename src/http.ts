import { constants } from "node:fs";
import { open } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import { field, hostedModeEnabled, type SecretTypeDescriptor, schema, secretsOfType, utf8 } from "@query-farm/vgi";
import { isCommuterSample } from "./commuter_samples.ts";
import { sampleBytes } from "./samples.ts";

export const MAX_DOWNLOAD_BYTES = 128 * 1024 * 1024;
export const TIMEOUT_MS = 30_000;
export type Secrets = Record<string, Record<string, unknown>>;

// A usable public allowlist for managed hosting without per-deployment settings.
// An explicit GTFS_FEEDS_JSON replaces the entire list, including with {}.
export const DEFAULT_FEEDS: Readonly<Record<string, string>> = {
  "mta-subway": "https://rrgtfsfeeds.s3.amazonaws.com/gtfs_subway.zip",
  "mta-subway-realtime": "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/nyct%2Fgtfs",
  "metro-north": "https://rrgtfsfeeds.s3.amazonaws.com/gtfsmnr.zip",
  "metro-north-realtime": "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/mnr%2Fgtfs-mnr",
  lirr: "https://rrgtfsfeeds.s3.amazonaws.com/gtfslirr.zip",
  "lirr-realtime": "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/lirr%2Fgtfs-lirr",
};

export function configuredFeeds(): Record<string, string> {
  let value: unknown;
  try {
    value = JSON.parse(process.env.GTFS_FEEDS_JSON ?? JSON.stringify(DEFAULT_FEEDS));
  } catch {
    throw new Error("GTFS_FEEDS_JSON must be an object mapping names to HTTP(S) feed URLs");
  }
  if (
    !value ||
    typeof value !== "object" ||
    Array.isArray(value) ||
    Object.entries(value).some(([k, v]) => !/^[a-zA-Z0-9_-]+$/.test(k) || typeof v !== "string")
  )
    throw new Error("Invalid GTFS_FEEDS_JSON feed mapping");
  return value as Record<string, string>;
}

export function resolveSource(source: string): string {
  if (source === "sample:schedule" || source === "sample:realtime" || isCommuterSample(source)) return source;
  if (!source.trim()) throw new Error("A nonempty feed URL, local path, or @configured-name is required");
  const restricted = hostedModeEnabled() || process.env.GTFS_RESTRICT_SOURCES === "1";
  let resolved = source;
  if (source.startsWith("@")) {
    const feeds = configuredFeeds();
    resolved = Object.hasOwn(feeds, source.slice(1)) ? (feeds[source.slice(1)] ?? "") : "";
    if (!resolved) throw new Error("Unknown configured feed name");
  } else if (restricted) {
    throw new Error("Hosted sources must use an operator-approved @configured-name");
  }
  if (restricted && !/^https?:\/\//i.test(resolved)) throw new Error("Hosted feeds must use HTTP(S)");
  if (/^https?:\/\//i.test(resolved)) {
    let url: URL;
    try {
      url = new URL(resolved);
    } catch {
      throw new Error("Invalid feed URL");
    }
    if (url.username || url.password) throw new Error("Feed URLs must not contain embedded credentials");
  } else if (/^[a-z][a-z0-9+.-]*:/i.test(resolved) && !resolved.startsWith("file:")) {
    throw new Error("Source must be an HTTP(S) URL or local file path");
  }
  return resolved;
}

const secretField = (name: string, doc: string) =>
  field(
    name,
    utf8(),
    true,
    new Map([
      ["redact", "true"],
      ["vgi_doc", doc],
    ]),
  );
export const HTTP_SECRET: SecretTypeDescriptor = {
  name: "gtfs_http",
  description: "HTTP feed credentials scoped to an exact origin (scheme, host and port).",
  schema: schema([
    secretField("origin", "Exact HTTP origin authorized to receive these credentials."),
    secretField("bearer_token", "Optional Authorization bearer token."),
    secretField("api_key", "Optional API key header value."),
    secretField("api_key_header", "API key header name; default X-API-Key."),
  ]),
};

export function authHeaders(url: string, secrets: Secrets): Record<string, string> {
  const origin = new URL(url).origin;
  const secret = secretsOfType(secrets, "gtfs_http").find((s) => s.origin === origin);
  const selected =
    secret ??
    (process.env.GTFS_HTTP_ORIGIN === origin
      ? {
          bearer_token: process.env.GTFS_HTTP_BEARER_TOKEN,
          api_key: process.env.GTFS_HTTP_API_KEY,
          api_key_header: process.env.GTFS_HTTP_API_KEY_HEADER,
        }
      : {});
  const headers: Record<string, string> = {};
  if (typeof selected.bearer_token === "string" && selected.bearer_token)
    headers.Authorization = `Bearer ${selected.bearer_token}`;
  if (typeof selected.api_key === "string" && selected.api_key) {
    const name =
      typeof selected.api_key_header === "string" && selected.api_key_header ? selected.api_key_header : "X-API-Key";
    if (
      !/^[A-Za-z0-9-]+$/.test(name) ||
      /^(host|content-length|connection|transfer-encoding|authorization|proxy-.*)$/i.test(name)
    )
      throw new Error("Invalid API key header name");
    headers[name] = selected.api_key;
  }
  if (Object.values(headers).some((v) => /[\r\n]/.test(v))) throw new Error("Invalid credential header value");
  return headers;
}

export function retryDelay(value: string | null, attempt: number, now = Date.now()): number {
  if (value) {
    const seconds = Number(value);
    const delay = Number.isFinite(seconds) ? seconds * 1000 : Date.parse(value) - now;
    if (Number.isFinite(delay)) return Math.max(0, delay);
  }
  return 250 * 2 ** attempt;
}

/** Error messages deliberately omit URLs and response bodies, which can contain credentials. */
export async function requestBytes(
  url: string,
  init: () => RequestInit = () => ({}),
  sleep = (ms: number) => Bun.sleep(ms),
): Promise<Uint8Array> {
  const parsed = new URL(url);
  if (!["http:", "https:"].includes(parsed.protocol) || parsed.username || parsed.password)
    throw new Error("Feed URLs must use HTTP(S), without embedded credentials");
  for (let attempt = 0; attempt < 3; attempt++) {
    let response: Response;
    try {
      const request = init();
      response = await fetch(url, {
        ...request,
        redirect: "error",
        signal: AbortSignal.timeout(TIMEOUT_MS),
        headers: {
          "User-Agent": "vgi-gtfs/0.1.0",
          Accept: "application/octet-stream, application/zip, application/x-protobuf",
          ...request.headers,
        },
      });
    } catch {
      if (attempt === 2)
        throw new Error("Feed request failed (network, redirect, or 30-second timeout); check the configured endpoint");
      await sleep(retryDelay(null, attempt));
      continue;
    }
    if (!response.ok) {
      await response.body?.cancel();
      if ((response.status === 429 || response.status >= 500) && attempt < 2) {
        const delay = retryDelay(response.headers.get("Retry-After"), attempt);
        if (delay > 30_000)
          throw new Error(`Feed HTTP ${response.status}; Retry-After exceeds the retry budget, retry the query later`);
        await sleep(delay);
        continue;
      }
      throw new Error(
        `Feed HTTP ${response.status}${response.status === 401 || response.status === 403 ? "; verify feed credentials" : ""}`,
      );
    }
    const length = Number(response.headers.get("content-length"));
    if (length > MAX_DOWNLOAD_BYTES) {
      await response.body?.cancel();
      throw new Error("Feed exceeds the 128 MiB download limit");
    }
    const reader = response.body?.getReader();
    if (!reader) throw new Error("Feed returned no response body");
    const chunks: Uint8Array[] = [];
    let size = 0;
    try {
      for (;;) {
        const chunk = await reader.read();
        if (chunk.done) break;
        size += chunk.value.length;
        if (size > MAX_DOWNLOAD_BYTES) throw new Error("limit");
        chunks.push(chunk.value);
      }
    } catch {
      await reader.cancel().catch(() => {});
      throw new Error(
        size > MAX_DOWNLOAD_BYTES
          ? "Feed exceeds the 128 MiB download limit"
          : "Feed body transfer failed or timed out",
      );
    } finally {
      reader.releaseLock();
    }
    const result = new Uint8Array(size);
    let offset = 0;
    for (const chunk of chunks) {
      result.set(chunk, offset);
      offset += chunk.length;
    }
    return result;
  }
  throw new Error("Feed retry budget exhausted");
}

export async function loadFeed(source: string, secrets: Secrets = {}): Promise<Uint8Array> {
  const resolved = resolveSource(source);
  const sample = sampleBytes(resolved);
  if (sample) return sample;
  if (/^https?:\/\//i.test(resolved)) {
    const headers = authHeaders(resolved, secrets);
    return requestBytes(resolved, () => ({ headers }));
  }
  let file: Awaited<ReturnType<typeof open>> | undefined;
  try {
    file = await open(
      resolved.startsWith("file:") ? fileURLToPath(resolved) : resolved,
      constants.O_RDONLY | constants.O_NONBLOCK,
    );
    const info = await file.stat();
    if (!info.isFile() || info.size > MAX_DOWNLOAD_BYTES) throw new Error("size");
    // Read a bounded amount even if the file grows after stat().
    const buffer = new Uint8Array(info.size + 1);
    let size = 0;
    while (size < buffer.length) {
      const { bytesRead } = await file.read(buffer, size, buffer.length - size, null);
      if (!bytesRead) break;
      size += bytesRead;
    }
    if (size !== info.size) throw new Error("changed");
    return buffer.subarray(0, size);
  } catch {
    throw new Error("Cannot read local feed: expected a readable regular file up to 128 MiB that is not changing");
  } finally {
    await file?.close();
  }
}
