import { useEffect, useRef, useState, type RefObject } from 'react';

/**
 * `value`, but changing at most once per `ms`: the first change shows at once, later ones wait for the interval to
 * end and the newest wins. Compared with `same`, so a new array with the same content is not a change. The busiest-
 * types table uses it so rows do not jump on every store update (plan step 4).
 */
export function useThrottled<T>(value: T, ms: number, same: (a: T, b: T) => boolean = Object.is): T {
  const [shown, setShown] = useState(value);
  const lastAt = useRef(Number.NEGATIVE_INFINITY);
  const latest = useRef(value);
  useEffect(() => {
    latest.current = value;
  }, [value]);

  useEffect(() => {
    if (same(value, shown)) return;
    const wait = lastAt.current + ms - Date.now();
    if (wait <= 0) {
      lastAt.current = Date.now();
      setShown(value);
      return;
    }
    const id = setTimeout(() => {
      lastAt.current = Date.now();
      setShown(latest.current);
    }, wait);
    return () => clearTimeout(id);
  }, [value, shown, ms, same]);

  return same(value, shown) ? value : shown;
}

export const sameList = (a: readonly string[], b: readonly string[]) =>
  a.length === b.length && a.every((x, i) => x === b[i]);

/** The element's content-box size, following resizes. Before the first measure (and in jsdom): the fallback. */
export function useElementSize(ref: RefObject<HTMLElement | null>, fallback = { width: 800, height: 320 }) {
  const [size, setSize] = useState(fallback);
  useEffect(() => {
    const el = ref.current;
    if (!el || typeof ResizeObserver === 'undefined') return;
    const ro = new ResizeObserver(([e]) => {
      if (!e) return;
      const width = Math.round(e.contentRect.width);
      const height = Math.round(e.contentRect.height);
      if (width > 0 && height > 0) setSize((s) => (s.width === width && s.height === height ? s : { width, height }));
    });
    ro.observe(el);
    return () => ro.disconnect();
  }, [ref]);
  return size;
}
