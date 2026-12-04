// Small HTTP helpers shared by the admin controllers.
import { BadRequestException } from '@nestjs/common';
import type { Response } from 'express';
import { BadIfMatchError, etagOf, parseIfMatch } from '../tenant-config/if-match.js';
import type { IfMatch } from '../tenant-config/if-match.js';

export const TENANT_ID_RE = /^[A-Za-z0-9_.-]{1,64}$/;

export function tenantParam(id: string): string {
  if (!TENANT_ID_RE.test(id)) throw new BadRequestException('tenantId must be 1-64 of [A-Za-z0-9_.-]');
  return id;
}

/** If-Match header -> IfMatch, 400 on garbage. */
export function ifMatchParam(h: string | undefined): IfMatch {
  try {
    return parseIfMatch(h);
  } catch (e) {
    if (e instanceof BadIfMatchError) throw new BadRequestException(e.message);
    throw e;
  }
}

export interface FieldError {
  path: string;
  message: string;
}

/** 400 with every field error (same shape for limits, rules and endpoints). */
export const invalid = (errors: FieldError[]) => new BadRequestException({ error: 'invalid', message: errors.map((e) => `${e.path || '(body)'}: ${e.message}`).join('; '), errors });

export const isPlainObject = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null && !Array.isArray(v);

export function setEtag(res: Response | undefined, version: number) {
  res?.setHeader('ETag', etagOf(version));
}

/** ?enabled=true|false -> boolean | undefined (400 otherwise). */
export function boolQuery(name: string, v: string | undefined): boolean | undefined {
  if (v === undefined || v === '') return undefined;
  if (v === 'true') return true;
  if (v === 'false') return false;
  throw new BadRequestException(`${name} must be true or false`);
}
