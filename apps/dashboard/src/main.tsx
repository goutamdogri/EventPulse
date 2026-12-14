import { Profiler, StrictMode, type ReactNode } from 'react';
import { createRoot } from 'react-dom/client';
import { Provider } from 'react-redux';
import { setupListeners } from '@reduxjs/toolkit/query';
import { App } from './app/App';
import { setupStore } from './app/store';
import { authStateFromStorage } from './features/auth/authSlice';
import '@fontsource-variable/bricolage-grotesque/standard.css';
import '@fontsource-variable/ibm-plex-sans/wght.css';
import './styles.css';
import { perfFlags } from './features/perf/perfFlags';
import { setSeriesCap } from './features/series/seriesSlice';

async function loadPerf() {
  const flags = perfFlags(window.location.search);
  if (!flags.perf && !flags.perMessage && !flags.uncapped) return null;
  if (flags.uncapped) setSeriesCap(Number.POSITIVE_INFINITY);
  const [{ installPerf }, ui] = await Promise.all([
    import('./features/perf/installPerf'),
    import('./features/perf/PerfOverlay'),
  ]);
  return { flags, ui, installed: flags.perf ? installPerf(flags) : null };
}

async function start() {
  // Mock mode (`make dashboard-mock`, vite --mode mock): MSW answers the HTTP API in the browser, no backend needed.
  // Never part of a production build: the import is behind a compile-time constant and tree-shaken away.
  if (import.meta.env.MODE === 'mock') {
    const { worker } = await import('./mocks/browser');
    await worker.start({ onUnhandledRequest: 'bypass', quiet: true });
  }

  // perf tooling (dashboard plan step 7): only in development, mock and perf builds (a production build has none of
  // it), and only when the URL asks
  let perf: Awaited<ReturnType<typeof loadPerf>> = null;
  // spelled out here, not PERF_BUILD: the bundler folds it only where it is written, and must drop the imports
  if (import.meta.env.DEV || import.meta.env.MODE === 'perf' || import.meta.env.MODE === 'mock')
    perf = await loadPerf();

  const store = setupStore(
    { auth: authStateFromStorage() },
    {
      before: perf?.installed ? [perf.installed.middleware] : [],
      realtime: { perMessage: perf?.flags.perMessage ?? false },
    },
  );
  perf?.installed?.attach(store.getState);
  setupListeners(store.dispatch); // refetchOnFocus / refetchOnReconnect

  let app: ReactNode = <App />;
  if (perf?.installed) {
    const { monitor } = perf.installed;
    const { PerfOverlay } = perf.ui;
    app = (
      <>
        <Profiler id="app" onRender={(_id, _phase, actualMs) => monitor.commit(actualMs)}>
          <App />
        </Profiler>
        <PerfOverlay monitor={monitor} />
      </>
    );
  }
  if (perf && (perf.flags.perMessage || perf.flags.uncapped)) {
    const { DevModeBanner } = perf.ui;
    app = (
      <>
        <DevModeBanner perMessage={perf.flags.perMessage} uncapped={perf.flags.uncapped} />
        {app}
      </>
    );
  }

  const root = document.getElementById('root');
  if (!root) throw new Error('#root missing');
  createRoot(root).render(
    <StrictMode>
      <Provider store={store}>{app}</Provider>
    </StrictMode>,
  );
}

void start();
