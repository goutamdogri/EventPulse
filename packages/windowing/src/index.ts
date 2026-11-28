// Stage 4 event-time windowing (pure, no I/O).
//   value     the numeric payload field (shared with the raw sink)                           S4-F1
//   windows   window specs and assignment (shared with the SQL reference and Path A)          S4-F7 / S4-F2
//   aggregate count / sum / min / max per window, mergeable                                    S4-F2
//   key       the deterministic window key (state key, later the Kafka key of aggregates.out)  S4-F2
//   state     keyed state of one partition, indexed by window end                              S4-F2
//   engine    assign + merge for one partition                                                 S4-F2
// Watermarks, timers, lateness and emission come in steps 4 and 5.
export { DEFAULT_VALUE_FIELD, extractValue, parseValuePath } from './value.js';
export type { ExtractedValue } from './value.js';
export {
  DEFAULT_PROCESSOR_WINDOWS,
  WINDOW_NAMES,
  WINDOW_SPECS,
  alignDown,
  assignWindows,
  isTumbling,
  parseWindowSpecs,
  validateSpec,
  windowSpec,
  windowStart,
  windowsPerEvent,
} from './windows.js';
export type { WindowName, WindowSpec } from './windows.js';
export { addEvent, aggIn, aggOut, emptyAgg, mergeAgg } from './aggregate.js';
export type { Agg, AggOut } from './aggregate.js';
export { keyString, parseKeyString } from './key.js';
export type { WindowKey } from './key.js';
export { PartitionState } from './state.js';
export type { StateStats, WindowEntry } from './state.js';
export { WindowEngine, mergeAcrossPartitions } from './engine.js';
export type { EngineEvent, EventResult, SnapshotFilter, SnapshotRow } from './engine.js';
