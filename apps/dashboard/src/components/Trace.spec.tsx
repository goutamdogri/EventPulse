import { render } from '@testing-library/react';
import { describe, expect, it } from 'vitest';
import { Trace, illustrativeSeries, tracePath } from './Trace';

describe('Trace', () => {
  it('the illustrative series is deterministic, steady, with one spike where asked', () => {
    const a = illustrativeSeries(200, 7, 0.5);
    expect(a).toEqual(illustrativeSeries(200, 7, 0.5));
    const peak = a.indexOf(Math.max(...a));
    expect(peak).toBe(100);
    const steady = a.slice(0, 90);
    expect(Math.max(...steady) / Math.min(...steady)).toBeLessThan(1.4);
    expect(a[peak]! / a[0]!).toBeGreaterThan(3);
  });

  it('the path spans the width and, from zero, puts a constant rate at the top', () => {
    expect(tracePath([1], 100, 10)).toBe('');
    expect(tracePath([0, 2, 4], 100, 10, 0)).toBe('M0.0 10.0 L50.0 5.0 L100.0 0.0');
    expect(tracePath([3, 3], 100, 10, 0, true)).toBe('M0.0 0.0 L100.0 0.0');
  });

  it('is decorative: hidden from assistive tech; drawing adds the reveal clip', () => {
    const { container, rerender } = render(<Trace values={[1, 2, 1]} />);
    const svg = container.querySelector('svg')!;
    expect(svg).toHaveAttribute('aria-hidden', 'true');
    expect(svg.querySelector('clipPath')).toBeNull();
    rerender(<Trace values={[1, 2, 1]} draw />);
    expect(container.querySelector('clipPath rect')).toHaveClass('motion-safe:animate-trace');
  });
});
