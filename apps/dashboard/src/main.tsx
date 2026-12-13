import { StrictMode } from 'react';
import { createRoot } from 'react-dom/client';
import { Provider } from 'react-redux';
import { setupListeners } from '@reduxjs/toolkit/query';
import { App } from './app/App';
import { setupStore } from './app/store';
import { authStateFromStorage } from './features/auth/authSlice';
import '@fontsource-variable/bricolage-grotesque/standard.css';
import '@fontsource-variable/ibm-plex-sans/wght.css';
import './styles.css';

async function start() {
  // Mock mode (`make dashboard-mock`, vite --mode mock): MSW answers the HTTP API in the browser, no backend needed.
  // Never part of a production build: the import is behind a compile-time constant and tree-shaken away.
  if (import.meta.env.MODE === 'mock') {
    const { worker } = await import('./mocks/browser');
    await worker.start({ onUnhandledRequest: 'bypass', quiet: true });
  }

  const store = setupStore({ auth: authStateFromStorage() });
  setupListeners(store.dispatch); // refetchOnFocus / refetchOnReconnect

  const root = document.getElementById('root');
  if (!root) throw new Error('#root missing');
  createRoot(root).render(
    <StrictMode>
      <Provider store={store}>
        <App />
      </Provider>
    </StrictMode>,
  );
}

void start();
