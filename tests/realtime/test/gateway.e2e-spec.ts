// Step 0 smoke test against the running gateway (make up): the lifecycle endpoints answer and Prometheus can read it.
import { GW_URL } from '../src/env.js';

describe('realtime-gateway is up (step 0)', () => {
  it('healthz and readyz answer 200', async () => {
    expect((await fetch(`${GW_URL}/healthz`)).status).toBe(200);
    const r = await fetch(`${GW_URL}/readyz`);
    expect(r.status).toBe(200);
    expect(await r.json()).toMatchObject({ status: 'ready', draining: false });
  });

  it('metrics carry the build info', async () => {
    const text = await (await fetch(`${GW_URL}/metrics`)).text();
    expect(text).toMatch(/ep_gw_build_info\{gateway="[^"]+",version="[^"]+",protocol="1"\} 1/);
  });
});
