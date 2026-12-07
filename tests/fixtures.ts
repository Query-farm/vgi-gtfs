import { strToU8, zipSync } from "fflate";
import bindings from "gtfs-realtime-bindings";

export function scheduleFixture(count = 5005): Uint8Array {
  return zipSync(
    Object.fromEntries(
      Object.entries({
        "agency.txt":
          "agency_id,agency_name,agency_url,agency_timezone\nA,Fixture Transit,https://example.org,America/New_York\n",
        "stops.txt":
          '\uFEFFstop_id,stop_name,stop_lat,stop_lon,parent_station\r\n001,"Grand Central, Main",40.75,-73.98,\r\n002,"Newark\nPenn",,,001\r\n',
        "routes.txt":
          "route_id,agency_id,route_short_name,route_long_name,route_type,route_color\nR1,A,1,Fixture Line,2,0000FF\n",
        "trips.txt":
          "route_id,service_id,trip_id,trip_headsign,direction_id\nR1,WK,0007,New York,0\nR1,WK,0008,Newark,1\n",
        "stop_times.txt":
          "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n" +
          Array.from({ length: count }, (_, i) => `0007,25:10:00,25:11:00,001,${i + 1}\n`).join(""),
        // Date-only calendar fixtures deliberately omit calendar.txt.
        "calendar_dates.txt": "service_id,date,exception_type\nWK,20261206,1\nWK,20261207,2\n",
        "shapes.txt":
          "shape_id,shape_pt_lat,shape_pt_lon,shape_pt_sequence,shape_dist_traveled\nS1,40.75,-73.98,1,0\nS1,40.76,-73.97,2,1.4\n",
        "frequencies.txt": "trip_id,start_time,end_time,headway_secs,exact_times\n0007,25:00:00,26:00:00,600,0\n",
        "transfers.txt": "from_stop_id,to_stop_id,transfer_type,min_transfer_time\n001,002,2,120\n",
        "feed_info.txt":
          "feed_publisher_name,feed_publisher_url,feed_lang,feed_version\nFixture Transit,https://example.org,en,test-v1\n",
        "fare_products.txt": "fare_product_id,fare_product_name,amount,currency\nF1,One ride,2.50,USD\n",
      }).map(([name, content]) => [name, strToU8(content)]),
    ),
  );
}

export function encodeRealtime(value: Record<string, unknown>): Uint8Array {
  const Type = bindings.transit_realtime.FeedMessage;
  return Type.encode(Type.fromObject(value)).finish();
}
export function realtimeFixture(count = 3): Uint8Array {
  return encodeRealtime({
    header: { gtfsRealtimeVersion: "2.0", timestamp: "1796580000" },
    entity: [
      {
        id: "trip",
        tripUpdate: {
          trip: { tripId: "0007", routeId: "R1", startDate: "20261206", directionId: 0 },
          timestamp: "1796580000",
          stopTimeUpdate: Array.from({ length: count }, (_, i) =>
            i === 0
              ? { stopId: "001", stopSequence: 1, arrival: { time: "1796580060", delay: 0 }, departure: { delay: -30 } }
              : i === 1
                ? { stopId: "002", stopSequence: 2, scheduleRelationship: "SKIPPED" }
                : { stopId: "003", stopSequence: i + 1, arrival: { delay: 90 }, scheduleRelationship: "NO_DATA" },
          ),
        },
      },
      { id: "cancel", tripUpdate: { trip: { tripId: "0008", routeId: "R1", scheduleRelationship: "CANCELED" } } },
      {
        id: "vehicle",
        vehicle: {
          trip: { tripId: "0007", routeId: "R1" },
          vehicle: { id: "V1", label: "Train 7" },
          position: { latitude: 40.75, longitude: -73.98, speed: 0 },
          timestamp: "1796580000",
        },
      },
      { id: "unknown_position", vehicle: { vehicle: { id: "V2" } } },
      {
        id: "alert",
        alert: {
          cause: "MAINTENANCE",
          effect: "SIGNIFICANT_DELAYS",
          headerText: {
            translation: [
              { text: "Retrasos", language: "es" },
              { text: "Track work", language: "en" },
            ],
          },
          descriptionText: { translation: [{ text: "Allow extra time", language: "en" }] },
          activePeriod: [{ start: "1796580000" }, { start: "1796666400", end: "1796670000" }],
          informedEntity: [{ routeId: "R1" }, { stopId: "001" }],
        },
      },
    ],
  });
}

export function fixtureServer() {
  const schedule = scheduleFixture();
  const rt = realtimeFixture();
  const attempts = new Map<string, number>();
  const requests: {
    path: string;
    method: string;
    apiKey: string | null;
    authorization: string | null;
  }[] = [];
  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    async fetch(req) {
      const url = new URL(req.url);
      const path = url.pathname;
      requests.push({
        path,
        method: req.method,
        authorization: req.headers.get("Authorization"),
        apiKey: req.headers.get("X-Test-Key"),
      });
      if (path === "/auth.pb" && req.headers.get("Authorization") !== "Bearer test-token")
        return new Response("invalid credentials", { status: 401 });
      if (path === "/bad") return new Response("secret-token-do-not-echo", { status: 403 });
      if (path === "/html") return new Response("<html>login</html>");
      if (path === "/redirect") return Response.redirect(`${url.origin}/data.zip`);
      if (path.startsWith("/retry")) {
        const n = attempts.get(path) ?? 0;
        attempts.set(path, n + 1);
        if (n === 0) return new Response("rate limited", { status: 429, headers: { "Retry-After": "0" } });
      }
      if (path === "/malformed.zip")
        return new Response(
          zipSync({
            "stop_times.txt": strToU8(
              "trip_id,stop_id,stop_sequence\n" +
                Array.from({ length: 3000 }, (_, i) => `T,S,${i}\n`).join("") +
                "T,S,not-an-int\n",
            ),
          }),
        );
      if (path.endsWith(".zip")) return new Response(schedule);
      if (path === "/empty.pb") return new Response(encodeRealtime({ header: { gtfsRealtimeVersion: "2.0" } }));
      if (path === "/large.pb") return new Response(realtimeFixture(5005));
      if (path.endsWith(".pb")) return new Response(rt);
      return new Response("not found", { status: 404 });
    },
  });
  return { server, url: `http://127.0.0.1:${server.port}`, requests };
}
