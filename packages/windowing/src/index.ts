// Stage 4 event-time windowing. Step 1 (S4-F1): value extraction shared with the raw sink. Step 2 (S4-F7): the window
// specs shared by the SQL reference, Path A and (later) the processor.
export { DEFAULT_VALUE_FIELD, extractValue, parseValuePath } from './value.js';
export type { ExtractedValue } from './value.js';
export { WINDOW_NAMES, WINDOW_SPECS, alignDown, isTumbling, validateSpec, windowSpec, windowsPerEvent } from './windows.js';
export type { WindowName, WindowSpec } from './windows.js';
