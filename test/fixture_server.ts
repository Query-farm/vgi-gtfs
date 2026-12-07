import {fixtureServer} from "../tests/fixtures.ts";
const mock=fixtureServer();
console.log(`PORT:${mock.server.port}`);
process.on("SIGTERM",()=>{mock.server.stop(true);process.exit(0);});
