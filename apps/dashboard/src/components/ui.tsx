import type { ButtonHTMLAttributes, InputHTMLAttributes } from 'react';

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
