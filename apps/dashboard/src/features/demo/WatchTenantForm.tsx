import { useState, type FormEvent } from 'react';
import { useAppDispatch, useAppSelector } from '../../app/hooks';
import { Button, Input } from '../../components/ui';
import { tenantKeys } from '../../services/tenantKeys';
import { tenantWatched } from '../realtime/realtimeActions';
import { selectWatched } from './usageSlice';

// Add a tenant to watch next to the signed-in one (the noisy-neighbour scene). The key goes to tenantKeys (this tab
// only) and is never shown again; Redux gets the label.

export const MAX_WATCHED = 3;

export function WatchTenantForm() {
  const dispatch = useAppDispatch();
  const watched = useAppSelector(selectWatched);
  const [label, setLabel] = useState('');
  const [key, setKey] = useState('');
  const [error, setError] = useState<string | null>(null);
  const full = watched.length >= MAX_WATCHED;

  const submit = (e: FormEvent) => {
    e.preventDefault();
    const l = label.trim();
    if (!l || !key.trim()) return setError('Enter a name and the tenant’s API key.');
    if (watched.some((w) => w.label === l)) return setError(`${l} is already watched.`);
    tenantKeys.set(l, key);
    dispatch(tenantWatched({ label: l }));
    setLabel('');
    setKey('');
    setError(null);
  };

  return (
    <section aria-labelledby="watch-title" className="rounded-sheet border border-dashed border-grid-strong p-5">
      <h2 id="watch-title" className="font-display text-[17px] font-medium tracking-[-0.01em]">
        Watch another tenant
      </h2>
      <p className="mt-0.5 max-w-prose text-sm text-graphite">
        Its usage shows next to yours, on its own connection. The key stays in this tab and is forgotten when you sign
        out.
      </p>
      <form onSubmit={submit} className="mt-4 flex flex-wrap items-end gap-3" noValidate>
        <label htmlFor="watch-label" className="flex min-w-40 flex-1 flex-col gap-1 text-sm text-graphite">
          Name
          <Input
            id="watch-label"
            value={label}
            onChange={(e) => setLabel(e.target.value)}
            placeholder="demo-noisy"
            disabled={full}
          />
        </label>
        <label htmlFor="watch-key" className="flex min-w-56 flex-[2] flex-col gap-1 text-sm text-graphite">
          API key
          <Input
            id="watch-key"
            type="password"
            autoComplete="off"
            spellCheck={false}
            value={key}
            onChange={(e) => setKey(e.target.value)}
            disabled={full}
          />
        </label>
        <Button type="submit" variant="primary" disabled={full}>
          Watch tenant
        </Button>
      </form>
      {(error || full) && (
        <p role="alert" className="mt-2 text-sm text-alarm">
          {error ?? `At most ${MAX_WATCHED} tenants can be watched at once.`}
        </p>
      )}
    </section>
  );
}
