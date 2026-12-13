import { screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it } from 'vitest';
import { App } from './App';
import { renderWithProviders } from '../test/utils';
import { keyRejected, selectHasKey } from '../features/auth/authSlice';
import { credentials } from '../services/credentials';
import { viewFromHash } from '../lib/useHashView';

describe('App shell', () => {
  it('asks for a key, then shows the views; the key goes to credentials, not to Redux or the URL', async () => {
    const user = userEvent.setup();
    const { store } = renderWithProviders(<App />);
    expect(screen.getByRole('form', { name: 'Enter API key' })).toBeInTheDocument();

    await user.type(screen.getByLabelText('API key'), 'k-123');
    await user.type(screen.getByLabelText('Name (optional)'), 'demo-acme');
    await user.click(screen.getByRole('button', { name: 'Open dashboard' }));

    expect(screen.getByRole('navigation', { name: 'Views' })).toBeInTheDocument();
    expect(screen.getByRole('heading', { name: 'Overview' })).toBeInTheDocument();
    expect(screen.getByText('demo-acme')).toBeInTheDocument();
    expect(screen.getByText('Not connected')).toBeInTheDocument();
    expect(credentials.get()).toBe('k-123');
    expect(JSON.stringify(store.getState())).not.toContain('k-123');
    expect(window.location.href).not.toContain('k-123');
  });

  it('switches views through the URL hash', async () => {
    const user = userEvent.setup();
    renderWithProviders(<App />, { preloadedState: { auth: { hasKey: true, label: null, rejected: null } } });
    await user.click(screen.getByRole('button', { name: 'Explore' }));
    expect(window.location.hash).toBe('#/explore');
    expect(await screen.findByRole('heading', { name: 'Explore' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Explore' })).toHaveAttribute('aria-current', 'page');
  });

  it('a rejected key returns to the gate with the reason', async () => {
    credentials.set('old');
    const { store } = renderWithProviders(<App />, {
      preloadedState: { auth: { hasKey: true, label: null, rejected: null } },
    });
    store.dispatch(keyRejected('revoked'));
    expect(await screen.findByRole('alert')).toHaveTextContent(/revoked/);
    expect(selectHasKey(store.getState())).toBe(false);
    expect(credentials.get()).toBeNull();
  });

  it('sign out forgets the key', async () => {
    const user = userEvent.setup();
    credentials.set('k');
    renderWithProviders(<App />, { preloadedState: { auth: { hasKey: true, label: null, rejected: null } } });
    await user.click(screen.getByRole('button', { name: 'Sign out' }));
    expect(screen.getByRole('form', { name: 'Enter API key' })).toBeInTheDocument();
    expect(credentials.get()).toBeNull();
  });
});

describe('viewFromHash', () => {
  it('maps the hash to a known view, defaulting to overview', () => {
    expect(viewFromHash('')).toBe('overview');
    expect(viewFromHash('#/alerts')).toBe('alerts');
    expect(viewFromHash('#/explore?from=1')).toBe('explore');
    expect(viewFromHash('#/nope')).toBe('overview');
  });
});
