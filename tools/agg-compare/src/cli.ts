// agg-compare (S4-F7). See args.ts for the commands and exit codes.
//   make agg-compare ARGS="compare --tenant acme --from 2026-11-28T10:00 --to 2026-11-28T11:00 --window 5m"
//   make agg-compare-all TENANT=acme FROM=2026-11-28T10:00 TO=2026-11-28T11:00     (reference vs path-b, every spec)
//   make path-a-backfill

import { SourceNotAvailableError, backfillPathA, compareAggs, fetchAggregates, formatDiffs } from '@eventpulse/agg-queries';
import { Ch, loadChConfig } from '@eventpulse/clickhouse';
import { USAGE, UsageError, parseArgs } from './args.ts';
import type { Args } from './args.ts';

async function main(): Promise<number> {
  let args: Args;
  try {
    args = parseArgs(process.argv.slice(2));
  } catch (e) {
    if (e instanceof UsageError) {
      console.error(`${e.message}\n\n${USAGE}`);
      return 64;
    }
    throw e;
  }
  if (args.cmd === 'help') {
    console.log(USAGE);
    return 0;
  }

  const ch = new Ch(loadChConfig(process.env, 'agg-compare'));
  try {
    if (args.cmd === 'backfill-path-a') {
      const res = await backfillPathA(ch, { force: args.force, log: (l) => console.log(`[path-a-backfill] ${ch.cfg.database}: ${l}`) });
      return res.length > 0 ? 0 : 1;
    }
    let allEqual = true;
    const results = [];
    for (const window of args.cmd === 'compare-all' ? args.windows : [args.window]) {
      const q = { tenant: args.tenant, window, from: args.from, to: args.to, types: args.types, pathBForm: args.pathBForm };
      const [left, right] = await Promise.all([fetchAggregates(ch, args.left, q), fetchAggregates(ch, args.right, q)]);
      const res = compareAggs(left, right, { tolerance: args.tolerance });
      allEqual &&= res.equal;
      if (args.json) results.push({ query: { ...q, left: args.left, right: args.right, database: ch.cfg.database }, ...res });
      else {
        console.log(`${ch.cfg.database} tenant ${args.tenant}, window ${window}, [${args.from.toISOString()}, ${args.to.toISOString()})${args.types.length ? `, types ${args.types.join(',')}` : ''}`);
        console.log(formatDiffs(res, { left: args.left, right: args.right }, args.limit));
        console.log(res.equal ? 'EQUAL' : 'DIFFERENT');
      }
    }
    if (args.json) console.log(JSON.stringify(args.cmd === 'compare' ? results[0] : { equal: allEqual, results }, null, 2));
    else if (args.cmd === 'compare-all') console.log(allEqual ? 'ALL EQUAL' : 'SOME DIFFERENT');
    return allEqual ? 0 : 1;
  } catch (e) {
    console.error(`[agg-compare] ${e instanceof SourceNotAvailableError ? '' : 'FAILED: '}${(e as Error).message}`);
    return 2;
  } finally {
    await ch.close();
  }
}

main().then(
  (code) => process.exit(code),
  (e) => {
    console.error(`[agg-compare] FAILED: ${(e as Error).stack}`);
    process.exit(2);
  },
);
