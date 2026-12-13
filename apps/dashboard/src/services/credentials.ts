// The tenant API key. Kept in memory and in sessionStorage (it survives a reload, not the tab), never in localStorage,
// never in a URL, never in Redux state (DevTools, state exports and error reports would see it). Read only by the RTK
// Query base query (Authorization: Bearer, same origin).
const STORAGE_KEY = 'ep.dashboard.apiKey';

export interface Credentials {
  get(): string | null;
  set(key: string): void;
  clear(): void;
}

/** Storage is injectable for tests; `null` keeps the key in memory only. */
export function createCredentials(storage: Pick<Storage, 'getItem' | 'setItem' | 'removeItem'> | null): Credentials {
  let current: string | null | undefined; // undefined: not read from storage yet
  return {
    get() {
      if (current === undefined) {
        try {
          current = storage?.getItem(STORAGE_KEY) ?? null;
        } catch {
          current = null; // storage disabled (privacy mode): memory only
        }
      }
      return current;
    },
    set(key) {
      const k = key.trim();
      if (!k) throw new Error('empty API key');
      current = k;
      try {
        storage?.setItem(STORAGE_KEY, k);
      } catch {
        // memory only
      }
    },
    clear() {
      current = null;
      try {
        storage?.removeItem(STORAGE_KEY);
      } catch {
        // nothing stored
      }
    },
  };
}

function sessionStorageOrNull(): Storage | null {
  try {
    return typeof sessionStorage === 'undefined' ? null : sessionStorage;
  } catch {
    return null;
  }
}

export const credentials: Credentials = createCredentials(sessionStorageOrNull());
