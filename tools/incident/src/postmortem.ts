// Postmortems (Stage 7 step 11.1): docs/postmortems/<yyyy-mm-dd>-<slug>.md from TEMPLATE.md.
//   check    the PRD's sections are there; every action item has an owner and a due date; once its due date has
//            passed, a verification ("Verified by": the commit, test or run that closes it). make postmortem-check.
//   actions  each action item without a tracking link becomes a GitHub issue (labels postmortem, action-item),
//            whose URL is written back into the table; or, without GitHub, a checklist in the file.
// Pure: parse / check / rewrite text; the CLI does the file and gh calls.

export const REQUIRED_SECTIONS = ['Summary and impact', 'Timeline', 'Root cause and contributing factors', 'What went well', 'What went poorly', 'Where we got lucky', 'Action items'];
const PLACEHOLDER = /^(|-|tbd|todo|\?|n\/a|<.*>|_+)$/i;
export const empty = (s: string | undefined) => PLACEHOLDER.test((s ?? '').trim());

export interface ActionItem {
  /** line index of the row in the file */
  line: number;
  n: string;
  action: string;
  owner: string;
  due: string;
  tracking: string;
  verified: string;
}

const cells = (line: string) => line.trim().replace(/^\|/, '').replace(/\|$/, '').split(/(?<!\\)\|/).map((c) => c.trim());

/** the headings (any level) of the document */
export const headings = (md: string) => md.split('\n').filter((l) => /^#{2,4}\s/.test(l)).map((l) => l.replace(/^#+\s*/, '').trim());

/** the first table after the "Action items" heading; columns found by name */
export function actionItems(md: string): ActionItem[] {
  const lines = md.split('\n');
  const start = lines.findIndex((l) => /^#{2,4}\s+Action items/i.test(l));
  if (start < 0) return [];
  let i = start + 1;
  while (i < lines.length && !lines[i].trim().startsWith('|')) {
    if (/^#{1,4}\s/.test(lines[i])) return [];
    i++;
  }
  if (i >= lines.length) return [];
  const head = cells(lines[i]).map((h) => h.toLowerCase());
  const col = (re: RegExp) => head.findIndex((h) => re.test(h));
  const c = { n: col(/^#|^no/), action: col(/action/), owner: col(/owner/), due: col(/due/), tracking: col(/track|issue|link/), verified: col(/verif/) };
  const out: ActionItem[] = [];
  for (let j = i + 2; j < lines.length && lines[j].trim().startsWith('|'); j++) {
    const r = cells(lines[j]);
    const get = (k: number) => (k >= 0 ? (r[k] ?? '') : '');
    if (r.every((x) => x === '')) continue;
    out.push({ line: j, n: get(c.n), action: get(c.action), owner: get(c.owner), due: get(c.due), tracking: get(c.tracking), verified: get(c.verified) });
  }
  return out;
}

export function check(md: string, today: string): string[] {
  const errs: string[] = [];
  const hs = headings(md).map((h) => h.toLowerCase());
  for (const s of REQUIRED_SECTIONS) if (!hs.some((h) => h.startsWith(s.toLowerCase()))) errs.push(`missing section "${s}"`);
  const items = actionItems(md).filter((a) => !empty(a.action));
  if (items.length === 0) errs.push('no action item');
  for (const a of items) {
    const id = `action ${a.n || a.line + 1} "${a.action.slice(0, 50)}"`;
    if (empty(a.owner)) errs.push(`${id}: no owner`);
    if (!/^\d{4}-\d{2}-\d{2}$/.test(a.due) || Number.isNaN(Date.parse(a.due))) errs.push(`${id}: due date must be YYYY-MM-DD, got "${a.due}"`);
    else if (a.due < today && empty(a.verified)) errs.push(`${id}: due ${a.due} has passed and it is not verified (Verified by: the commit, test or run that closes it)`);
  }
  return errs;
}

/** the row of `a` with its tracking cell set to `url` (the header decides which cell) */
export function setTracking(md: string, a: ActionItem, url: string): string {
  const lines = md.split('\n');
  let top = a.line;
  while (top > 0 && lines[top - 1].trim().startsWith('|')) top--;
  const head = cells(lines[top]).map((h) => h.toLowerCase());
  const k = head.findIndex((h) => /track|issue|link/.test(h));
  if (k < 0) throw new Error('the action items table has no Tracking column');
  const r = cells(lines[a.line]);
  r[k] = url;
  lines[a.line] = `| ${r.join(' | ')} |`;
  return lines.join('\n');
}

/** "### Checklist" under the action items: one box per item, ticked when verified (replaces an earlier one) */
export function withChecklist(md: string): string {
  const items = actionItems(md).filter((a) => !empty(a.action));
  const block = ['### Checklist (tools/incident actions --checklist)', '', ...items.map((a) => `- [${empty(a.verified) ? ' ' : 'x'}] ${a.action} (owner ${a.owner || '?'}, due ${a.due || '?'})${empty(a.verified) ? '' : `: verified by ${a.verified}`}`)].join('\n');
  const re = /### Checklist \(tools\/incident actions --checklist\)\n\n(?:- \[[ x]\] .*\n?)*/;
  if (re.test(md)) return md.replace(re, `${block}\n`);
  const lines = md.split('\n');
  const last = Math.max(...actionItems(md).map((a) => a.line));
  lines.splice(last + 1, 0, '', block);
  return lines.join('\n');
}

export function issueArgs(slug: string, a: ActionItem, repoUrlOfFile: string): string[] {
  return [
    'issue',
    'create',
    '--title',
    `[postmortem ${slug}] ${a.action}`,
    '--label',
    'postmortem',
    '--label',
    'action-item',
    '--body',
    `Action item ${a.n} of the postmortem ${repoUrlOfFile}\n\nOwner: ${a.owner}\nDue: ${a.due}\n\nClose it with the commit, test or run that verifies it, and put that in the postmortem's "Verified by" column.`,
  ];
}
