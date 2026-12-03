// Stage 4 aggregate queries: one row shape for the SQL reference, Path A (and Path B from S4-F6), and the
// window-by-window comparison used by tools/agg-compare and the golden tests.
export { PATH_B_FORMS, PATH_B_TABLES, SOURCES, SourceNotAvailableError, fetchAggregates, fetchTopTypes, isoFromCh, loadSql, normalize, queriesDir } from './sources.js';
export type { AggQuery, AggRow, AggSource, PathBForm, TopType } from './sources.js';
export { compareAggs, fieldDiffs, floatEqual, formatDiffs } from './compare.js';
export type { CompareOptions, CompareResult, DiffKind, FieldDiff, WindowDiff } from './compare.js';
export { PATH_A_TARGETS, backfillPathA } from './backfill.js';
export type { BackfillResult, BackfillTarget } from './backfill.js';
