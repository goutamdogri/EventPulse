import { Registry } from '@prometheus-io/client';
import { loadConfig } from '../config.js';
import { SchemaService } from './schema.service.js';

// C11: ep_schema_writer_ready says whether this API can serialize. No registry is contacted here: the service is
// built but onModuleInit() (the lookup) is never called, so an Avro API stays "not ready".
describe('SchemaService metrics (C11)', () => {
  it('ep_schema_writer_ready is 0 for Avro before the writer id is known, then 1', async () => {
    const registry = new Registry();
    const svc = new SchemaService(loadConfig({ API_KEYS: 'k:t', SERIALIZATION: 'avro', SCHEMA_REGISTRY_URL: 'http://127.0.0.1:9' }), registry);
    expect(await registry.metrics()).toContain('ep_schema_writer_ready 0');
    svc.serde!.useWriterId(7); // what a successful lookup does
    expect(await registry.metrics()).toContain('ep_schema_writer_ready 1');
  });

  it('ep_schema_writer_ready is 1 with SERIALIZATION=json (no registry at all)', async () => {
    const registry = new Registry();
    new SchemaService(loadConfig({ API_KEYS: 'k:t', SERIALIZATION: 'json' }), registry);
    expect(await registry.metrics()).toContain('ep_schema_writer_ready 1');
  });
});
