import '@testing-library/jest-dom/vitest';
import { cleanup } from '@testing-library/react';
import { afterAll, afterEach, beforeAll } from 'vitest';
import { server } from '../mocks/node';
import { credentials } from '../services/credentials';

// HTTP is mocked at the network layer (MSW), never by mocking fetch or RTK Query. A request without a handler fails.
beforeAll(() => server.listen({ onUnhandledRequest: 'error' }));
afterEach(() => {
  server.resetHandlers();
  cleanup();
  credentials.clear();
  sessionStorage.clear();
  window.location.hash = '';
});
afterAll(() => server.close());
