import { setupWorker } from 'msw/browser';
import { handlers } from './handlers';

// Mock mode only (vite --mode mock): the service worker file is in mock-public/, which only that mode serves.
export const worker = setupWorker(...handlers);
