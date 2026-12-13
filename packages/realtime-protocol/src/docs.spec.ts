// Step 11: docs/realtime-protocol.md is checked against this package. Every frame type, close code, error code,
// snapshot reason, channel and pipeline state the package defines must be named in the document, so a new frame or
// code cannot ship undocumented (the dashboard plan builds its client from the document and this package).
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { CloseCode, ERROR_CODES } from './codes.js';
import { CHANNELS, PIPELINE_STATES, SNAPSHOT_REASONS } from './frames.js';

const DOC = readFileSync(resolve(import.meta.dirname, '../../../docs/realtime-protocol.md'), 'utf8');
const FRAMES_SRC = readFileSync(resolve(import.meta.dirname, 'frames.ts'), 'utf8');
/** `x` or "x" (inline code or a JSON example) */
const named = (x: string | number) => DOC.includes(`\`${x}\``) || DOC.includes(`"${x}"`) || new RegExp(`\\b${x}\\b`).test(DOC);

describe('docs/realtime-protocol.md covers the package', () => {
  it('every frame type (client and server)', () => {
    const types = [...new Set([...FRAMES_SRC.matchAll(/^\s+type: '([a-z_]+)';$/gm)].map((m) => m[1]!))];
    expect(types.length).toBeGreaterThan(10);
    expect(types.filter((t) => !DOC.includes(`\`${t}\``) && !DOC.includes(`"type": "${t}"`) && !DOC.includes(`"type":"${t}"`))).toEqual([]);
  });

  it('every close code and error code', () => {
    expect(Object.values(CloseCode).filter((c) => !named(c))).toEqual([]);
    expect(ERROR_CODES.filter((c) => !DOC.includes(`\`${c}\``))).toEqual([]);
  });

  it('every snapshot reason, channel and pipeline state', () => {
    expect([...SNAPSHOT_REASONS, ...CHANNELS, ...PIPELINE_STATES].filter((x) => !DOC.includes(`\`${x}\``))).toEqual([]);
  });
});
