import { quantile } from './prober.js';

describe('freshness summary', () => {
  it('nearest-rank quantiles', () => {
    const s = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
    expect([quantile(s, 0.5), quantile(s, 0.99), quantile([], 0.5), quantile([4], 0.99)]).toEqual([5, 10, null, 4]);
  });
});
