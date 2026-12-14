import { useCallback, useSyncExternalStore } from 'react';

// Four views, no nesting: the view is the URL hash (#/overview), so a link or a reload opens the same one. No router.
export const TAB_VIEWS = ['overview', 'alerts', 'explore', 'demo'] as const;
/**
 * Views with no tab: `#/debug` shows the realtime connection's raw frames (dashboard plan step 1); `#/video` is the
 * Demo view's one-screen layout for recording (step 6).
 */
export const HIDDEN_VIEWS = ['debug', 'video'] as const;
export const VIEWS = [...TAB_VIEWS, ...HIDDEN_VIEWS] as const;
export type View = (typeof VIEWS)[number];
export const DEFAULT_VIEW: View = 'overview';

export function viewFromHash(hash: string): View {
  const name = hash.replace(/^#\/?/, '').split(/[/?]/)[0];
  return (VIEWS as readonly string[]).includes(name ?? '') ? (name as View) : DEFAULT_VIEW;
}

const subscribe = (onChange: () => void) => {
  window.addEventListener('hashchange', onChange);
  return () => window.removeEventListener('hashchange', onChange);
};

export function useHashView(): [View, (v: View) => void] {
  const view = useSyncExternalStore(
    subscribe,
    () => viewFromHash(window.location.hash),
    () => DEFAULT_VIEW,
  );
  const go = useCallback((v: View) => {
    window.location.hash = `#/${v}`;
  }, []);
  return [view, go];
}
