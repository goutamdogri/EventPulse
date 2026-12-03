// The flood tenant of the isolation test, as its own process (so its load does not share an event loop with the
// client that measures the normal tenants). Prints one JSON line: summarize(openLoop(...)).
//   node src/flood.ts <url> <apiKey> <ratePerS> <seconds> [padBytes]
import { openLoop, summarize } from './load.ts';

const [url, apiKey, rate, seconds, pad] = process.argv.slice(2);
const r = await openLoop({ url, apiKey, ratePerS: Number(rate), seconds: Number(seconds), padBytes: pad ? Number(pad) : undefined, maxSockets: 512 });
process.stdout.write(`${JSON.stringify(summarize(r))}\n`);
