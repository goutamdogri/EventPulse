import { setupServer } from 'msw/node';
import { handlers } from './handlers';

// Tests: started once in src/test/setup.ts; a test overrides a handler with server.use(...).
export const server = setupServer(...handlers);
