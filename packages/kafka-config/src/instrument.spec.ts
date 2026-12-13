import { Registry } from '@prometheus-io/client';
import { KafkaClientMetrics } from '@eventpulse/metrics';
import { groupOfConfig, instrumentConsumer, instrumentProducer } from './instrument.js';

const metric = async (r: Registry) => r.metrics();

describe('standard Kafka client metrics (S7-F8)', () => {
  it('producer: records and ack duration by topic, errors counted and rethrown', async () => {
    const r = new Registry();
    const m = new KafkaClientMetrics(r, 'svc');
    let fail = false;
    const p = instrumentProducer({ send: async () => (fail ? Promise.reject(new Error('down')) : [{ partition: 0 }]) }, m);
    await p.send({ topic: 'events.raw', messages: [{}, {}, {}] });
    fail = true;
    await expect(p.send({ topic: 'events.raw', messages: [{}] })).rejects.toThrow('down');
    const t = await metric(r);
    expect(t).toContain('ep_producer_records_total{service="svc",topic="events.raw",outcome="ok"} 3');
    expect(t).toContain('ep_producer_records_total{service="svc",topic="events.raw",outcome="error"} 1');
    expect(t).toContain('ep_producer_ack_duration_seconds_count{service="svc",topic="events.raw"} 1');
  });

  it('consumer: batch records, duration and lag after the batch; assignment changes and assigned partitions', async () => {
    const r = new Registry();
    const m = new KafkaClientMetrics(r, 'svc');
    let assignment = [{ topic: 't', partition: 0 }, { topic: 't', partition: 1 }];
    let handler: any;
    const fake = {
      run: async (cfg: any) => {
        handler = cfg;
      },
      connect: async () => undefined,
      disconnect: async () => undefined,
      assignment: () => assignment,
    };
    const c = instrumentConsumer(fake, m, 'g1', 10);
    await c.connect();
    await c.run({ eachBatch: async () => undefined });
    await handler.eachBatch({ batch: { topic: 't', partition: 1, highWatermark: '120', messages: [{ offset: '98' }, { offset: '99' }] } });
    await new Promise((res) => setTimeout(res, 30));
    assignment = [{ topic: 't', partition: 0 }];
    await new Promise((res) => setTimeout(res, 30));
    let t = await metric(r);
    expect(t).toContain('ep_consumer_records_total{service="svc",topic="t",outcome="ok"} 2');
    expect(t).toContain('ep_consumer_lag{service="svc",topic="t",partition="1"} 20');
    expect(t).toContain('ep_consumer_batch_duration_seconds_count{service="svc",topic="t"} 1');
    expect(t).toContain('ep_consumer_rebalances_total{service="svc",group="g1",reason="assign"} 1');
    expect(t).toContain('ep_consumer_rebalances_total{service="svc",group="g1",reason="revoke"} 1');
    expect(t).toContain('ep_consumer_assigned_partitions{service="svc",group="g1"} 1');
    await c.disconnect();
    t = await metric(r);
    expect(t).toContain('ep_consumer_assigned_partitions{service="svc",group="g1"} 0');
  });

  it('consumer: a throwing handler counts its records as errors and still throws', async () => {
    const r = new Registry();
    const m = new KafkaClientMetrics(r, 'svc');
    let handler: any;
    const c = instrumentConsumer({ run: async (cfg: any) => void (handler = cfg), connect: async () => undefined, disconnect: async () => undefined, assignment: () => [] }, m, 'g');
    await c.run({ eachMessage: async () => Promise.reject(new Error('poison')) });
    await expect(handler.eachMessage({ topic: 'x', partition: 0, message: { offset: '1' } })).rejects.toThrow('poison');
    expect(await metric(r)).toContain('ep_consumer_records_total{service="svc",topic="x",outcome="error"} 1');
  });

  it('group of a consumer config', () => {
    expect(groupOfConfig({ kafkaJS: { groupId: 'a' } })).toBe('a');
    expect(groupOfConfig({ 'group.id': 'b' })).toBe('b');
    expect(groupOfConfig(undefined)).toBe('unknown');
  });
});
