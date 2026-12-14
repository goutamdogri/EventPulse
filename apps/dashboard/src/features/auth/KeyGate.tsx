import { useId, useState, type FormEvent } from 'react';
import { useAppDispatch, useAppSelector } from '../../app/hooks';
import { enterKey, selectKeyRejected } from './authSlice';
import { Button, Input } from '../../components/ui';
import { LogoMark, Trace } from '../../components/Trace';

const REJECTION_TEXT = {
  bad_key: 'That key was refused. Check it, or use another key for this tenant.',
  revoked: 'That key has been revoked. Use another key for this tenant.',
} as const;

/**
 * The first screen. The pen trace across a strip of graph paper is the product's identity (steady traffic, a spike,
 * back to steady); it draws in once. Paste a tenant API key: it stays in this tab only (sessionStorage), never in
 * the URL or in Redux.
 */
export function KeyGate() {
  const dispatch = useAppDispatch();
  const rejected = useAppSelector(selectKeyRejected);
  const [key, setKey] = useState('');
  const [label, setLabel] = useState('');
  const keyId = useId();
  const labelId = useId();
  const hintId = useId();

  const submit = (e: FormEvent) => {
    e.preventDefault();
    if (!key.trim()) return;
    dispatch(enterKey(key, label));
    setKey('');
  };

  return (
    <main className="flex min-h-screen flex-col justify-center gap-10 py-12 sm:gap-14">
      <div className="mx-auto w-full max-w-5xl px-6 sm:px-10">
        <h1 className="flex items-center gap-4 font-display text-6xl font-normal tracking-[-0.045em] sm:text-8xl">
          <LogoMark className="h-9 w-16 shrink-0 text-pen sm:h-14 sm:w-24" />
          EventPulse
        </h1>
        <p className="mt-4 max-w-xl text-lg text-graphite">
          Watch your tenant’s events move through the pipeline as they happen: throughput, freshness and alerts.
        </p>
      </div>

      <div className="h-44 py-5 sm:h-60">
        <Trace draw points={220} className="h-full w-full text-pen" strokeWidth={2.25} />
      </div>

      <form
        onSubmit={submit}
        aria-label="Enter API key"
        className="mx-4 grid max-w-5xl gap-x-4 gap-y-3 rounded-sheet border border-grid-strong/70 bg-sheet p-6 shadow-card sm:mx-auto sm:w-[calc(100%-5rem)] sm:grid-cols-[minmax(0,1.6fr)_minmax(0,1fr)_auto] sm:items-end sm:p-8"
      >
        <div className="grid gap-1.5">
          <label htmlFor={keyId} className="font-medium">
            API key
          </label>
          <Input
            id={keyId}
            type="password"
            autoComplete="off"
            spellCheck={false}
            aria-describedby={hintId}
            aria-invalid={rejected ? true : undefined}
            value={key}
            onChange={(e) => setKey(e.target.value)}
          />
        </div>
        <div className="grid gap-1.5">
          <label htmlFor={labelId} className="font-medium">
            Name <span className="font-normal text-graphite">(optional)</span>
          </label>
          <Input
            id={labelId}
            type="text"
            value={label}
            placeholder="demo-acme"
            onChange={(e) => setLabel(e.target.value)}
          />
        </div>
        <Button type="submit" variant="primary" disabled={!key.trim()}>
          Open dashboard
        </Button>
        <p id={hintId} className="text-sm text-graphite sm:col-span-3">
          The key stays in this tab and decides which tenant you see.
        </p>
        {rejected && (
          <p role="alert" className="rounded-field bg-alarm-soft px-3 py-2 text-alarm sm:col-span-3">
            {REJECTION_TEXT[rejected]}
          </p>
        )}
      </form>
    </main>
  );
}
