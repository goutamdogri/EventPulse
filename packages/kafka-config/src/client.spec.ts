import { CONSUMER_BUFFER_DEFAULTS, withConsumerBuffers } from './client.js';

describe('consumer buffer defaults (librdkafka prefetch is outside the V8 heap)', () => {
  it('bounds the prefetch queue and the fetch size of every consumer', () => {
    const c = withConsumerBuffers({ kafkaJS: { groupId: 'g' } });
    expect(c['queued.max.messages.kbytes']).toBe(16_384);
    expect(c['fetch.max.bytes']).toBe(16 * 1024 * 1024);
    expect(c.kafkaJS).toEqual({ groupId: 'g' });
  });

  it("a consumer's own setting wins", () => {
    const c = withConsumerBuffers({ 'queued.max.messages.kbytes': 1024 });
    expect(c['queued.max.messages.kbytes']).toBe(1024);
    expect(c['fetch.max.bytes']).toBe(CONSUMER_BUFFER_DEFAULTS['fetch.max.bytes']);
  });

  it('no config at all still gets the bounds', () => {
    expect(withConsumerBuffers(undefined)).toEqual(CONSUMER_BUFFER_DEFAULTS);
  });
});
