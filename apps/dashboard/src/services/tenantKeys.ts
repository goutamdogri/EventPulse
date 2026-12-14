// Keys of the extra tenants the Demo view watches (dashboard plan step 6: `noisy` next to `acme`). Like the main key
// (credentials.ts): in memory and in sessionStorage only, never in Redux, a URL or a log. Redux holds the labels.
// Read only by the base query, through the TENANT_HEADER a request names (services/api.ts).
const STORAGE_KEY = 'ep.dashboard.tenantKeys';

export interface TenantKeys {
  get(label: string): string | null;
  /** labels in the order they were added */
  labels(): string[];
  set(label: string, key: string): void;
  remove(label: string): void;
  clear(): void;
}

type Store = Pick<Storage, 'getItem' | 'setItem' | 'removeItem'>;

export function createTenantKeys(storage: Store | null): TenantKeys {
  let map: Map<string, string> | undefined;
  const load = () => {
    if (map) return map;
    map = new Map();
    try {
      const raw = storage?.getItem(STORAGE_KEY);
      const parsed: unknown = raw ? JSON.parse(raw) : [];
      if (Array.isArray(parsed))
        for (const e of parsed)
          if (Array.isArray(e) && typeof e[0] === 'string' && typeof e[1] === 'string') map.set(e[0], e[1]);
    } catch {
      // unreadable or no storage: memory only
    }
    return map;
  };
  const save = () => {
    try {
      if (load().size) storage?.setItem(STORAGE_KEY, JSON.stringify([...load()]));
      else storage?.removeItem(STORAGE_KEY);
    } catch {
      // memory only
    }
  };
  return {
    get: (label) => load().get(label) ?? null,
    labels: () => [...load().keys()],
    set(label, key) {
      const l = label.trim();
      const k = key.trim();
      if (!l || !k) throw new Error('empty label or key');
      load().set(l, k);
      save();
    },
    remove(label) {
      load().delete(label);
      save();
    },
    clear() {
      load().clear();
      save();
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

export const tenantKeys: TenantKeys = createTenantKeys(sessionStorageOrNull());
