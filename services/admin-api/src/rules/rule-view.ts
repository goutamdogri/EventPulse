import type { RuleDefinition } from '@eventpulse/rules';

/** What the API returns for a rule (and what a rule event carries): ids and bookkeeping, then the definition. */
export type RuleView = {
  rule_id: string;
  tenant_id: string;
  enabled: boolean;
  version: number;
  created_at: string;
  updated_at: string;
} & RuleDefinition;

export const RULE_COLS = 'rule_id, tenant_id, definition, enabled, version, created_at, updated_at';

export function ruleView(r: Record<string, unknown>): RuleView {
  return {
    rule_id: r.rule_id as string,
    tenant_id: r.tenant_id as string,
    enabled: r.enabled as boolean,
    version: Number(r.version),
    created_at: (r.created_at as Date).toISOString(),
    updated_at: (r.updated_at as Date).toISOString(),
    ...(r.definition as RuleDefinition),
  };
}
