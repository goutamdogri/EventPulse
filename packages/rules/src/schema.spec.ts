// schemas/rules/rule.schema.json documents the rule body for API clients; parseRule is the authority. This keeps
// the two from drifting: the same enums, patterns and bounds.
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { ENDPOINT_ID_RE } from './id.js';
import { EVENT_TYPE_RE, METRICS, OPS, SEVERITIES, WINDOWS } from './model.js';

const schema = JSON.parse(readFileSync(resolve(import.meta.dirname, '../../../schemas/rules/rule.schema.json'), 'utf8'));
const p = schema.properties;

it('rule.schema.json matches the parser: enums, patterns, bounds', () => {
  expect(p.metric.enum).toEqual([...METRICS]);
  expect(p.window.enum).toEqual([...WINDOWS]);
  expect(p.condition.properties.op.enum).toEqual([...OPS]);
  expect(p.severity.enum).toEqual([...SEVERITIES]);
  expect(new RegExp(p.event_type.pattern).source).toBe(EVENT_TYPE_RE.source);
  expect(p.action.properties.endpoint_id.pattern).toBe(ENDPOINT_ID_RE.source);
  expect([p.for_windows.minimum, p.for_windows.maximum, p.clear_windows.maximum, p.cooldown_s.maximum]).toEqual([1, 60, 60, 86_400]);
  expect([p.name.maxLength, p.description.maxLength]).toEqual([128, 1024]);
});
