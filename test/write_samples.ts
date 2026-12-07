import { realtimeFixture, scheduleFixture } from "../tests/fixtures.ts";
// Regenerate bundled samples deliberately; they are synthetic and independent of live feeds.
await Bun.write(new URL("../src/samples.ts", import.meta.url),
 `import { commuterSampleBytes } from "./commuter_samples.ts";\n` +
 `// Small, synthetic demonstration feeds; no network or real passenger data.\n` +
 `const schedule = ${JSON.stringify(Buffer.from(scheduleFixture(3)).toString("base64"))};\n` +
 `const realtime = ${JSON.stringify(Buffer.from(realtimeFixture()).toString("base64"))};\n` +
 `export function sampleBytes(source: string): Uint8Array | undefined {\n` +
 ` const encoded = source === "sample:schedule" ? schedule : source === "sample:realtime" ? realtime : undefined;\n` +
 ` return encoded ? Buffer.from(encoded, "base64") : commuterSampleBytes(source);\n}\n`);
