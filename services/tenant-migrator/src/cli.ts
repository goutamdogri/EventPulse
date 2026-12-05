// tenant-migrator CLI (Stage 6, step 6a, S6-F6): the migrations in the directory, without the HTTP process.
//
//   node dist/cli.js migrate --tenant t1 --to s3 [--by alice]     a PLANNED migration (a running migrator picks it up)
//   node dist/cli.js status [<migration_id>]                        one migration with its transitions, or the active ones
//   node dist/cli.js list [--state COPYING] [--tenant t1]
//   node dist/cli.js abort <migration_id> [--reason "..."]          -> ABORTING (a migrator cleans the target)
//   node dist/cli.js resume <migration_id>                           clears the error, frees the lease
// DIRECTORY_URL (or a PgBouncer DATABASE_URL to derive it from): services/tenant-migrator/.env.
import { parseArgs } from 'node:util';
import { directoryUrlFromEnv } from '@eventpulse/pg';
import { MigrationStore, openDirectory } from '@eventpulse/shard-router';
import type { Migration, MigrationState } from '@eventpulse/shard-router';

const { positionals, values } = parseArgs({ allowPositionals: true, options: { tenant: { type: 'string' }, to: { type: 'string' }, by: { type: 'string' }, state: { type: 'string' }, reason: { type: 'string' }, json: { type: 'boolean' } } });
const url = directoryUrlFromEnv(process.env);
if (!url) {
  console.error('DIRECTORY_URL (or a PgBouncer DATABASE_URL) is required');
  process.exit(2);
}
const dir = openDirectory({ url, name: 'tenant-migrator-cli', max: 1 });
const store = new MigrationStore(dir);
const operator = values.by ?? process.env.USER ?? 'cli';
const line = (m: Migration) => `${m.migrationId}  ${m.tenantId.padEnd(24)} ${m.sourceShard} -> ${m.targetShard}  ${m.state.padEnd(10)} token ${m.leaseToken}${m.leaseOwner ? `  leased by ${m.leaseOwner}` : ''}${m.error ? `  error: ${m.error}` : ''}`;

async function main(): Promise<number> {
  const [cmd, id] = positionals;
  switch (cmd) {
    case 'migrate': {
      if (!values.tenant || !values.to) throw new Error('migrate --tenant <id> --to <shard>');
      const m = await store.plan({ tenantId: values.tenant, targetShard: values.to, createdBy: operator });
      console.log(values.json ? JSON.stringify(m, null, 2) : `planned ${line(m)}`);
      return 0;
    }
    case 'status': {
      if (!id) {
        for (const m of (await store.list()).filter((x) => x.state !== 'DONE' && x.state !== 'ABORTED')) console.log(line(m));
        return 0;
      }
      const m = await store.get(id);
      const t = await store.transitions(id);
      if (values.json) console.log(JSON.stringify({ migration: m, transitions: t }, null, 2));
      else {
        console.log(line(m));
        console.log(`progress ${JSON.stringify(m.progress)}`);
        for (const x of t) console.log(`  ${String(x.seq).padStart(3)} ${x.at.toISOString()} ${String(x.fromState ?? '-').padEnd(10)} -> ${x.toState.padEnd(10)} by ${x.operator} (token ${x.leaseToken})${Object.keys(x.detail).length ? ` ${JSON.stringify(x.detail)}` : ''}`);
      }
      return 0;
    }
    case 'list':
      for (const m of await store.list({ state: values.state as MigrationState | undefined, tenantId: values.tenant })) console.log(line(m));
      return 0;
    case 'abort':
      if (!id) throw new Error('abort <migration_id>');
      console.log(line(await store.abort(id, operator, values.reason ?? 'operator abort')));
      return 0;
    case 'resume':
      if (!id) throw new Error('resume <migration_id>');
      console.log(line(await store.resume(id, operator)));
      return 0;
    default:
      console.error('usage: tenant-migrator migrate --tenant t --to s3 | status [id] | list [--state S] | abort id [--reason r] | resume id');
      return 2;
  }
}

main()
  .then((code) => (process.exitCode = code))
  .catch((e) => {
    console.error((e as Error).message);
    process.exitCode = 1;
  })
  .finally(() => dir.o.pool.end());
