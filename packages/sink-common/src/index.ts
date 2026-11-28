// Shared by the sinks (consumer-sink until it is retired in S4-F9, sink-clickhouse from S4-F1).
export { DESERIALIZE_CODES, parseMessage } from './parse.js';
export type { EventRow, ParseError, ParseErrorCode, ParseOptions, ParseResult, RawMessage } from './parse.js';
export { DLQ_HEADERS, DLQ_META_INSERT, DlqMetaStore, DlqPublisher, dlqMetaColumns, originOf, toDlqMessage } from './dlq.js';
export type { DeadLetter, DlqContext, DlqMessage, DlqRecorder, DlqSink, PublishedLetter } from './dlq.js';
