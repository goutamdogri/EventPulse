import type { ButtonHTMLAttributes, InputHTMLAttributes, SelectHTMLAttributes } from 'react';

// Shared primitives, styled with Tailwind utilities over the "strip chart" tokens (src/styles.css). Variants are
// plain class maps; callers add layout through `className`. Flat on purpose: no shadows, no gradients.

export const cx = (...parts: (string | false | null | undefined)[]) => parts.filter(Boolean).join(' ');

const BUTTON = {
  /** the one action of a screen: blue pen ink */
  primary:
    'rounded-field bg-pen px-5 py-2.5 font-medium text-sheet transition-colors hover:bg-pen-deep ' +
    'disabled:cursor-not-allowed disabled:bg-grid-strong disabled:text-sheet',
  /** secondary actions */
  quiet:
    'rounded-field px-3 py-2 text-graphite transition-colors hover:bg-sheet hover:text-ink ' +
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
        'w-full rounded-field border border-grid-strong bg-sheet px-3 py-2.5 text-ink',
        'placeholder:text-graphite/60 hover:border-graphite',
        'focus:border-pen focus:outline-none focus-visible:outline-none focus:ring-3 focus:ring-pen-soft',
        className,
      )}
      {...props}
    />
  );
}

export function Select({ className, ...props }: SelectHTMLAttributes<HTMLSelectElement>) {
  return (
    <select
      className={cx(
        'cursor-pointer rounded-field border border-grid-strong bg-sheet py-2 pr-8 pl-3 text-ink',
        'hover:border-graphite focus:border-pen focus:outline-none focus:ring-3 focus:ring-pen-soft',
        className,
      )}
      {...props}
    />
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
    <fieldset className="inline-flex rounded-field border border-grid-strong bg-sheet p-0.5">
      <legend className="sr-only">{label}</legend>
      {options.map((o) => (
        <button
          key={o.value}
          type="button"
          aria-pressed={o.value === value}
          onClick={() => onChange(o.value)}
          className={cx(
            'cursor-pointer rounded-[6px] px-3 py-1.5 text-sm transition-colors',
            o.value === value ? 'bg-pen text-sheet' : 'text-graphite hover:bg-paper hover:text-ink',
          )}
        >
          {o.label}
        </button>
      ))}
    </fieldset>
  );
}
