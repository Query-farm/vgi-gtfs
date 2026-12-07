import { expect, test } from "bun:test";
import { resolveSource } from "../src/http.ts";

test("hosted default feeds work without configuration and operator mappings replace them", () => {
  const prior = process.env.GTFS_FEEDS_JSON;
  const hosted = process.env.VGI_ORCHARD_HOSTED;
  try {
    process.env.VGI_ORCHARD_HOSTED = "true";
    delete process.env.GTFS_FEEDS_JSON;
    expect(resolveSource("@mta-subway")).toBe("https://rrgtfsfeeds.s3.amazonaws.com/gtfs_subway.zip");
    expect(resolveSource("@metro-north-realtime")).toContain("mnr%2Fgtfs-mnr");
    expect(() => resolveSource("@mta-subway/../../private")).toThrow();
    process.env.GTFS_FEEDS_JSON = '{"custom":"https://example.org/feed.zip"}';
    expect(resolveSource("@custom")).toBe("https://example.org/feed.zip");
    expect(() => resolveSource("@mta-subway")).toThrow();
    process.env.GTFS_FEEDS_JSON = "{}";
    expect(() => resolveSource("@custom")).toThrow();
  } finally {
    if (prior === undefined) delete process.env.GTFS_FEEDS_JSON;
    else process.env.GTFS_FEEDS_JSON = prior;
    if (hosted === undefined) delete process.env.VGI_ORCHARD_HOSTED;
    else process.env.VGI_ORCHARD_HOSTED = hosted;
  }
});

test("all SDK hosted flag spellings enforce source restrictions", () => {
  const prior = process.env.VGI_ORCHARD_HOSTED;
  try {
    for (const flag of ["1", "true", "yes", "ON"]) {
      process.env.VGI_ORCHARD_HOSTED = flag;
      for (const source of [
        "/etc/passwd",
        "file:///etc/passwd",
        "http://127.0.0.1/feed",
        "http://169.254.169.254/",
        "https://example.org/feed",
      ])
        expect(() => resolveSource(source)).toThrow();
      expect(() => resolveSource("sample:schedule")).not.toThrow();
    }
  } finally {
    if (prior === undefined) delete process.env.VGI_ORCHARD_HOSTED;
    else process.env.VGI_ORCHARD_HOSTED = prior;
  }
});
