import type { ButtonHTMLAttributes, InputHTMLAttributes, SelectHTMLAttributes } from 'react';

// Shared primitives, styled with Tailwind utilities over the "soft studio" tokens (src/styles.css). Variants are
// plain class maps; callers add layout through `className`. Pills for actions, soft filled fields.

export const cx = (...parts: (string | false | null | undefined)[]) => parts.filter(Boolean).join(' ');

const BUTTON = {
  /** the one action of a screen: an ink pill */
  primary:
    'rounded-full bg-ink px-5 py-2.5 font-medium text-sheet transition-colors hover:bg-ink/85 ' +
    'disabled:cursor-not-allowed disabled:bg-grid-strong disabled:text-graphite',
  /** secondary actions: an outlined pill */
  quiet:
    'rounded-full border border-grid-strong bg-sheet px-4 py-2 text-ink transition-colors hover:bg-paper ' +
    'disabled:cursor-not-allowed disabled:opacity-50',
} as const;

export function Button({
  variant = 'quiet',
  className,
  type = 'button',
  ...props
}: ButtonHTMLAttributes<HTMLButtonElement> & { variant?: keyof typeof BUTTON }) {
  return <button type={type} className={cx('cursor-pointer', BUTTON[variant], className)} {...props} />;
}

export function Input({ className, ...props }: InputHTMLAttributes<HTMLInputElement>) {
  return (
    <input
      className={cx(
        'w-full rounded-field border border-transparent bg-paper px-3.5 py-2.5 text-ink',
        'placeholder:text-graphite/70 hover:border-grid-strong focus:bg-sheet',
        'focus:border-pen focus:outline-none focus-visible:outline-none focus:ring-3 focus:ring-pen-soft',
        className,
      )}
      {...props}
    />
  );
}

/** A native select (keyboard and screen readers as the platform does them) with the system's chevron instead of the
 *  browser's arrow. */
export function Select({ className, ...props }: SelectHTMLAttributes<HTMLSelectElement>) {
  return (
    <span className="relative inline-flex w-full sm:w-auto">
      <select
        className={cx(
          'cursor-pointer appearance-none rounded-full border border-grid-strong bg-sheet py-1.5 pr-9 pl-4 text-ink',
          'hover:bg-paper focus:border-pen focus:outline-none focus:ring-3 focus:ring-pen-soft',
          className,
        )}
        {...props}
      />
      <svg
        aria-hidden="true"
        viewBox="0 0 12 12"
        className="pointer-events-none absolute top-1/2 right-3 size-3 -translate-y-1/2 text-graphite"
      >
        <path d="M2.5 4.5 6 8l3.5-3.5" fill="none" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" />
      </svg>
    </span>
  );
}

/** One choice of a few, as a row of buttons (presets): `aria-pressed` on the chosen one. */
export function Segmented<T extends string>({
  label,
  options,
  value,
  onChange,
}: {
  label: string;
  options: readonly { value: T; label: string }[];
  value: T | null;
  onChange: (v: T) => void;
}) {
  return (
    <fieldset className="inline-flex rounded-full bg-paper p-1">
      <legend className="sr-only">{label}</legend>
      {options.map((o) => (
        <button
          key={o.value}
          type="button"
          aria-pressed={o.value === value}
          onClick={() => onChange(o.value)}
          className={cx(
            'cursor-pointer rounded-full px-3.5 py-1.5 text-sm transition-colors',
            o.value === value ? 'bg-sheet font-medium text-ink shadow-card' : 'text-graphite hover:text-ink',
          )}
        >
          {o.label}
        </button>
      ))}
    </fieldset>
  );
}

/** A small change pill: green up, red down, grey when flat or unknown. */
export function Delta({ value, className }: { value: number | null; className?: string }) {
  if (value === null || !Number.isFinite(value)) return null;
  const pct = value * 100;
  const flat = Math.abs(pct) < 0.5;
  const tone = flat ? 'bg-paper text-graphite' : pct > 0 ? 'bg-live-soft text-live' : 'bg-alarm-soft text-alarm';
  const sign = flat ? '' : pct > 0 ? '+' : '−';
  return (
    <span
      className={cx(
        'inline-flex items-center gap-0.5 rounded-full px-2 py-0.5 text-xs font-medium tabular-nums',
        tone,
        className,
      )}
    >
      {!flat && (
        <svg aria-hidden="true" viewBox="0 0 10 10" className={cx('size-2.5', pct < 0 && 'rotate-90')}>
          <path d="M2.5 7.5 7.5 2.5M3.5 2.5h4v4" fill="none" stroke="currentColor" strokeWidth="1.4" />
        </svg>
      )}
      {sign}
      {Math.abs(pct) >= 10 ? Math.round(Math.abs(pct)) : Math.abs(pct).toFixed(1)}%
    </span>
  );
}
