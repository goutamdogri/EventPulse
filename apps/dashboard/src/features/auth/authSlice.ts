import { createSlice, type PayloadAction } from '@reduxjs/toolkit';
import { credentials } from '../../services/credentials';
import type { AppThunk } from '../../app/store';

// What Redux knows about the key: whether there is one, a name the user gave it, and why it was refused. The key
// itself lives in services/credentials.ts only.
export type KeyRejection = 'bad_key' | 'revoked';

export interface AuthState {
  hasKey: boolean;
  label: string | null;
  rejected: KeyRejection | null;
}

const initialState: AuthState = { hasKey: false, label: null, rejected: null };

export const authSlice = createSlice({
  name: 'auth',
  initialState,
  reducers: {
    keyEntered(state, action: PayloadAction<{ label: string | null }>) {
      state.hasKey = true;
      state.label = action.payload.label;
      state.rejected = null;
    },
    /** A 401 from the API (bad key) or a 4010 close (revoked). The listener clears the stored key. */
    keyRejected(state, action: PayloadAction<KeyRejection>) {
      state.hasKey = false;
      state.rejected = action.payload;
    },
    signedOut(state) {
      state.hasKey = false;
      state.label = null;
      state.rejected = null;
    },
  },
  selectors: {
    selectHasKey: (s) => s.hasKey,
    selectKeyLabel: (s) => s.label,
    selectKeyRejected: (s) => s.rejected,
  },
});

export const { keyEntered, keyRejected, signedOut } = authSlice.actions;
export const { selectHasKey, selectKeyLabel, selectKeyRejected } = authSlice.selectors;

/** Store the key outside Redux, then record that there is one. */
export const enterKey =
  (key: string, label?: string): AppThunk =>
  (dispatch) => {
    credentials.set(key);
    dispatch(keyEntered({ label: label?.trim() || null }));
  };

/** Initial auth state from a key kept in sessionStorage by an earlier page load. */
export const authStateFromStorage = (): AuthState => ({ ...initialState, hasKey: credentials.get() !== null });
