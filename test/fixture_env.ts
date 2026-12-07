import {fixtureServer} from "../tests/fixtures.ts";

const mock=fixtureServer();
const env:Record<string,string>={GTFS_FEEDS_JSON:JSON.stringify({schedule:mock.url+"/data.zip",realtime:mock.url+"/data.pb"}),MTA_BUS_API_KEY:"fixture-key",NJTRANSIT_RAIL_TOKEN:"fixture-token",NJTRANSIT_BUS_TOKEN:"fixture-token"};
console.log(JSON.stringify(env));
process.on("SIGTERM",()=>{mock.server.stop(true);process.exit(0);});
