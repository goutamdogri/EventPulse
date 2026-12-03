// Stage 4 event-time windowing (pure, no I/O).
//   value     the numeric payload field (shared with the raw sink)                           S4-F1
//   windows   window specs and assignment (shared with the SQL reference and Path A)          S4-F7 / S4-F2
//   aggregate count / sum / min / max per window, mergeable                                    S4-F2
//   key       the deterministic window key (state key, later the Kafka key of aggregates.out)  S4-F2
//   state     keyed state of one partition, indexed by window end                              S4-F2
//   engine    assign + classify + merge, fire / evict, for one partition                       S4-F2 / S4-F3
//   watermark per-partition and global watermarks, idleness                                    S4-F3
//   emitter   versions, emission kinds, pending (unacked) records                              S4-F4
//   dedup     per-partition event dedup bounded by the lateness horizon                       S4-F6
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
export type { AdvanceResult, EngineEvent, EngineOptions, EngineSnapshot, EventResult, SnapshotFilter, SnapshotRow } from './engine.js';
export { DEFAULT_WATERMARK_OPTIONS, IDLE_ADVANCE_MODES, WatermarkTracker } from './watermark.js';
export { EMIT_KINDS, PendingEmissions, buildRecord, versionOf } from './emitter.js';
export type { AggregateRecord, EmitKind, PendingSnapshot } from './emitter.js';
export type { IdleAdvance, PartitionClock, RemoteClock, WatermarkOptions, WatermarkSnapshot } from './watermark.js';
export { DedupIndex } from './dedup.js';
export type { DedupSnapshot } from './dedup.js';
