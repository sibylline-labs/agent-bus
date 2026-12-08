/**
 * `bus-envelope@1` contract, subject grammar, pattern matcher, and strict/tolerant
 * validators for Olympus Bus events (including `executor.event` MCP Events).
 *
 * Pure Web Standard TypeScript — zero Node or runtime-specific imports.
 */

export const BUS_ENVELOPE_SCHEMA = "bus-envelope@1" as const;

export const ISO_UTC_DATETIME =
  /^((\d\d[2468][048]|\d\d[13579][26]|\d\d0[48]|[02468][048]00|[13579][26]00)-02-29|\d{4}-((0[13578]|1[02])-(0[1-9]|[12]\d|3[01])|(0[469]|11)-(0[1-9]|[12]\d|30)|(02)-(0[1-9]|1\d|2[0-8])))T([01]\d|2[0-3]):[0-5]\d(:[0-5]\d(\.\d+)?)?Z$/;

export const BUS_ACTIONS = {
  "linear.issue": ["create", "update", "remove"],
  "linear.comment": ["create", "update", "remove"],
  "linear.document": ["create", "update", "remove"],
  "gh.pull_request": [
    "assigned",
    "auto_merge_disabled",
    "auto_merge_enabled",
    "closed",
    "converted_to_draft",
    "demilestoned",
    "dequeued",
    "edited",
    "enqueued",
    "labeled",
    "locked",
    "milestoned",
    "opened",
    "ready_for_review",
    "reopened",
    "review_request_removed",
    "review_requested",
    "stacked",
    "synchronize",
    "unassigned",
    "unlabeled",
    "unlocked",
  ],
  "gh.pull_request_review": ["dismissed", "edited", "submitted"],
  "gh.pull_request_review_comment": ["created", "deleted", "edited"],
  "gh.issue_comment": ["created", "deleted", "edited", "pinned", "unpinned"],
  "gh.check_suite": ["completed", "requested", "rerequested"],
  "gh.workflow_run": ["completed", "in_progress", "requested"],
  ask: ["created", "answered", "withdrawn"],
  "logfire.alert": ["fired", "cleared", "errored"],
  "executor.event": ["emitted"],
  "yak.checkpoint": ["triaged", "fix-started", "pr-open", "merged", "released", "fixed", "wont-fix"],
} as const;

export type BusType = keyof typeof BUS_ACTIONS;
export type BusAction = (typeof BUS_ACTIONS)[BusType][number];
export const BUS_TYPES = Object.keys(BUS_ACTIONS) as readonly BusType[];

export const ACTOR_TRUST = ["operator", "ours", "external"] as const;
export type ActorTrust = (typeof ACTOR_TRUST)[number];

export const LINEAR_STATE_TYPES = ["triage", "backlog", "unstarted", "started", "completed", "canceled"] as const;
export type LinearStateType = (typeof LINEAR_STATE_TYPES)[number];

export const LINEAR_CHANGED_FIELDS = [
  "assignee",
  "cycle",
  "delegate",
  "description",
  "due_date",
  "estimate",
  "labels",
  "parent",
  "priority",
  "project",
  "project_milestone",
  "state",
  "title",
] as const;
export type LinearChangedField = (typeof LINEAR_CHANGED_FIELDS)[number];

export const GH_STATUSES = ["queued", "in_progress", "completed", "requested", "waiting", "pending"] as const;
export type GhStatus = (typeof GH_STATUSES)[number];

export const GH_CONCLUSIONS = [
  "success",
  "failure",
  "neutral",
  "cancelled",
  "skipped",
  "timed_out",
  "action_required",
  "stale",
  "startup_failure",
] as const;
export type GhConclusion = (typeof GH_CONCLUSIONS)[number];

export const ASK_DOORS = ["one-way", "two-way"] as const;
export type AskDoor = (typeof ASK_DOORS)[number];

export const ASK_VIAS = ["slack", "cli", "dash", "timeout"] as const;
export type AskVia = (typeof ASK_VIAS)[number];

export const GH_REVIEW_STATES = ["approved", "changes_requested", "commented", "dismissed"] as const;
export type GhReviewState = (typeof GH_REVIEW_STATES)[number];

export const COMMENT_KINDS = [
  "gate_receipt",
  "doctrine",
  "close_ledger",
  "claim_notice",
  "deploy_wait",
  "review_verdict",
  "handback",
] as const;
export type CommentKind = (typeof COMMENT_KINDS)[number];

export const GATE_VERDICTS = ["pass", "fail", "blocking"] as const;
export type GateVerdict = (typeof GATE_VERDICTS)[number];

export const SUBJECT_MAX = 255;
export const SUBJECTS_MAX = 16;
export const LOGFIRE_ROWS_MAX = 10_000;
export const LINEAR_LABEL_IDS_MAX = 64;

export const GH_REPO_PATTERN = "[a-z0-9][a-z0-9-]{0,38}/[a-z0-9._-]{1,100}";
export const EXECUTOR_APP_PATTERN = "[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?";
export const EXECUTOR_EVENT_PATTERN = "(?=[a-z0-9._-]{1,64}$)[a-z0-9]+(?:[._-][a-z0-9]+)*";

const LINEAR_KEY = "[A-Z0-9]{2,10}-[1-9][0-9]*";
const GH_CHECK_RE = new RegExp(`^gh:check:(${GH_REPO_PATTERN})@([0-9a-f]{40})$`);
const GH_PR_RE = new RegExp(`^gh:pr:(${GH_REPO_PATTERN})#([1-9][0-9]{0,9})$`);
const GH_REPO_RE = new RegExp(`^gh:repo:(${GH_REPO_PATTERN})$`);
const LINEAR_ISSUE_RE = new RegExp(`^linear:issue:(${LINEAR_KEY})$`);
const LINEAR_PROJECT_RE = /^linear:project:([a-z0-9]+(?:-[a-z0-9]+)*)$/;
const LINEAR_DOCUMENT_RE = /^linear:document:([a-z0-9]+(?:-[a-z0-9]+)*)$/;
const LINEAR_TEAM_RE = /^linear:team:([A-Z0-9]{2,10})$/;
const LOGFIRE_ALERT_RE = /^logfire:alert:([0-9a-f-]{36})$/;
const LOGFIRE_PROJECT_RE = /^logfire:project:([a-z0-9][a-z0-9-]{0,62})$/;
const YAK_OBSERVATION_RE = /^yak:observation:([0-9A-HJKMNP-TV-Z]{26})$/;
const EXECUTOR_APP_RE = new RegExp(`^executor:app:(${EXECUTOR_APP_PATTERN})$`);
const EXECUTOR_EVENT_RE = new RegExp(`^executor:event:(${EXECUTOR_APP_PATTERN})\\.(${EXECUTOR_EVENT_PATTERN})$`);

const EXECUTOR_APP_ONLY_RE = new RegExp(`^${EXECUTOR_APP_PATTERN}$`);
const EXECUTOR_EVENT_ONLY_RE = new RegExp(`^${EXECUTOR_EVENT_PATTERN}$`);
export const EXECUTOR_ID_RE = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$/;
const ACTOR_REF_RE = /^[A-Za-z0-9][A-Za-z0-9._:[\]-]{0,127}$/;
const DELIVERY_ID_RE = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
const HEAD_SHA_RE = /^[0-9a-f]{40}$/;
const ULID_RE = /^[0-9A-HJKMNP-TV-Z]{26}$/;
const OPTION_ID_RE = /^[a-z0-9][a-z0-9_-]{0,39}$/;
const LINEAR_LABEL_ID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const PREFIX_RE = /^(?:gh|linear|logfire|yak|executor):[!-)+-~]*$/;

const DASH_REPORT = "https://dash.sibylline.group/yak/support/".replaceAll(".", "\\.");
const SOURCE_URL =
  /https:\/\/linear\.app\/[a-z0-9-]{1,64}\/(?:issue\/[A-Z0-9]{2,10}-[1-9][0-9]*(?:#comment-[0-9a-f-]{8,36})?|project\/[a-z0-9]+(?:-[a-z0-9]+)*|document\/[a-z0-9]+(?:-[a-z0-9]+)*)|https:\/\/github\.com\/[A-Za-z0-9-]{1,39}\/[A-Za-z0-9._-]{1,100}(?:\/[A-Za-z0-9._-]{1,100}){0,6}(?:#[A-Za-z0-9_-]{1,64})?|https:\/\/logfire-(?:us|eu)\.pydantic\.dev\/[a-z0-9][a-z0-9-]{0,62}\/[a-z0-9][a-z0-9-]{0,62}\/alerts\/[0-9a-f-]{36}(?:\?alertRunId=[0-9a-f-]{36})?|https:\/\/app\.executor\.sh/;
const BUS_URL_RE = new RegExp(`^(?:${SOURCE_URL.source}|${DASH_REPORT}[0-9A-HJKMNP-TV-Z]{26})$`);

export type ParsedSubject =
  | { readonly kind: "gh:check"; readonly repo: string; readonly sha: string }
  | { readonly kind: "gh:pr"; readonly repo: string; readonly number: number }
  | { readonly kind: "gh:repo"; readonly repo: string }
  | { readonly kind: "linear:issue"; readonly key: string }
  | { readonly kind: "linear:project"; readonly slug: string }
  | { readonly kind: "linear:document"; readonly slug: string }
  | { readonly kind: "linear:team"; readonly key: string }
  | { readonly kind: "logfire:alert"; readonly id: string }
  | { readonly kind: "logfire:project"; readonly slug: string }
  | { readonly kind: "yak:observation"; readonly id: string }
  | { readonly kind: "executor:app"; readonly app: string }
  | { readonly kind: "executor:event"; readonly app: string; readonly event: string };

export function parseSubject(raw: unknown): ParsedSubject | null {
  if (typeof raw !== "string" || raw.length > SUBJECT_MAX) return null;
  let m: RegExpExecArray | null;
  if ((m = GH_CHECK_RE.exec(raw))) return { kind: "gh:check", repo: m[1]!, sha: m[2]! };
  if ((m = GH_PR_RE.exec(raw))) return { kind: "gh:pr", repo: m[1]!, number: Number(m[2]) };
  if ((m = GH_REPO_RE.exec(raw))) return { kind: "gh:repo", repo: m[1]! };
  if ((m = LINEAR_ISSUE_RE.exec(raw))) return { kind: "linear:issue", key: m[1]! };
  if ((m = LINEAR_PROJECT_RE.exec(raw))) return { kind: "linear:project", slug: m[1]! };
  if ((m = LINEAR_DOCUMENT_RE.exec(raw))) return { kind: "linear:document", slug: m[1]! };
  if ((m = LINEAR_TEAM_RE.exec(raw))) return { kind: "linear:team", key: m[1]! };
  if ((m = LOGFIRE_ALERT_RE.exec(raw))) return { kind: "logfire:alert", id: m[1]! };
  if ((m = LOGFIRE_PROJECT_RE.exec(raw))) return { kind: "logfire:project", slug: m[1]! };
  if ((m = YAK_OBSERVATION_RE.exec(raw))) return { kind: "yak:observation", id: m[1]! };
  if ((m = EXECUTOR_APP_RE.exec(raw))) return { kind: "executor:app", app: m[1]! };
  if ((m = EXECUTOR_EVENT_RE.exec(raw))) return { kind: "executor:event", app: m[1]!, event: m[2]! };
  return null;
}

export function formatSubject(subject: ParsedSubject): string {
  switch (subject.kind) {
    case "gh:check":
      return `gh:check:${subject.repo}@${subject.sha}`;
    case "gh:pr":
      return `gh:pr:${subject.repo}#${subject.number}`;
    case "gh:repo":
      return `gh:repo:${subject.repo}`;
    case "linear:issue":
      return `linear:issue:${subject.key}`;
    case "linear:project":
      return `linear:project:${subject.slug}`;
    case "linear:document":
      return `linear:document:${subject.slug}`;
    case "linear:team":
      return `linear:team:${subject.key}`;
    case "logfire:alert":
      return `logfire:alert:${subject.id}`;
    case "logfire:project":
      return `logfire:project:${subject.slug}`;
    case "yak:observation":
      return `yak:observation:${subject.id}`;
    case "executor:app":
      return `executor:app:${subject.app}`;
    case "executor:event":
      return `executor:event:${subject.app}.${subject.event}`;
  }
}

export type SubjectPattern =
  | { readonly kind: "exact"; readonly subject: string }
  | { readonly kind: "prefix"; readonly prefix: string };

export function parseSubjectPattern(raw: unknown): SubjectPattern | null {
  if (typeof raw !== "string" || raw.length > SUBJECT_MAX) return null;
  if (raw.endsWith("*")) {
    const prefix = raw.slice(0, -1);
    return PREFIX_RE.test(prefix) ? { kind: "prefix", prefix } : null;
  }
  return parseSubject(raw) ? { kind: "exact", subject: raw } : null;
}

export function matchSubject(pattern: SubjectPattern, subject: string): boolean {
  return pattern.kind === "exact" ? pattern.subject === subject : subject.startsWith(pattern.prefix);
}

/** A subscription filter term: positive subject/glob or negative `!subject|glob` mute. */
export type SubscriptionRule =
  | { readonly kind: "include"; readonly pattern: SubjectPattern }
  | { readonly kind: "exclude"; readonly pattern: SubjectPattern };

export function parseSubscriptionRule(raw: unknown): SubscriptionRule | null {
  if (typeof raw !== "string" || raw.length === 0 || raw.length > SUBJECT_MAX + 1) return null;
  if (raw.startsWith("!")) {
    const pattern = parseSubjectPattern(raw.slice(1));
    return pattern ? { kind: "exclude", pattern } : null;
  }
  const pattern = parseSubjectPattern(raw);
  return pattern ? { kind: "include", pattern } : null;
}

export function matchesSubscriptionRules(rules: readonly SubscriptionRule[], subjects: readonly string[]): boolean {
  let included = false;
  for (const rule of rules) {
    if (rule.kind === "exclude" && subjects.some((s) => matchSubject(rule.pattern, s))) {
      return false;
    }
    if (rule.kind === "include" && subjects.some((s) => matchSubject(rule.pattern, s))) {
      included = true;
    }
  }
  return included;
}

export interface BusFacts {
  readonly state_type?: LinearStateType;
  readonly from_state_type?: LinearStateType;
  readonly changed?: readonly LinearChangedField[];
  readonly priority?: number;
  readonly merged?: boolean;
  readonly draft?: boolean;
  readonly head_sha?: string;
  readonly status?: GhStatus;
  readonly conclusion?: GhConclusion;
  readonly review_state?: GhReviewState;
  readonly ask_id?: string;
  readonly option?: string;
  readonly door?: AskDoor;
  readonly blocking?: boolean;
  readonly via?: AskVia;
  readonly comment_kind?: CommentKind;
  readonly gate_verdict?: GateVerdict;
  readonly rows?: number;
  readonly app?: string;
  readonly event?: string;
  readonly event_id?: string;
  readonly subscription_id?: string;
  readonly label_ids?: readonly string[];
}

export interface BusEnvelope {
  readonly envelope: typeof BUS_ENVELOPE_SCHEMA;
  readonly type: BusType;
  readonly action: BusAction;
  readonly subjects: readonly string[];
  readonly actor: string;
  readonly actor_trust: ActorTrust;
  readonly url: string;
  readonly occurred_at: string;
  readonly delivery_id: string;
  readonly facts: BusFacts;
}

export type DecodeResult<T> = { readonly ok: true; readonly value: T } | { readonly ok: false; readonly error: string };

const ENVELOPE_KEYS = new Set([
  "envelope",
  "type",
  "action",
  "subjects",
  "actor",
  "actor_trust",
  "url",
  "occurred_at",
  "delivery_id",
  "facts",
]);

const FACT_KEYS = new Set([
  "state_type",
  "from_state_type",
  "changed",
  "priority",
  "merged",
  "draft",
  "head_sha",
  "status",
  "conclusion",
  "review_state",
  "ask_id",
  "option",
  "door",
  "blocking",
  "via",
  "comment_kind",
  "gate_verdict",
  "rows",
  "app",
  "event",
  "event_id",
  "subscription_id",
  "label_ids",
]);

function isPlainRecord(raw: unknown): raw is Record<string, unknown> {
  return typeof raw === "object" && raw !== null && !Array.isArray(raw);
}

function inList<T extends string>(list: readonly T[], value: unknown): value is T {
  return typeof value === "string" && (list as readonly string[]).includes(value);
}

function decodeUniqueStringArray<T extends string>(
  raw: unknown,
  min: number,
  max: number,
  check: (item: string) => item is T,
): readonly T[] | null {
  if (!Array.isArray(raw) || raw.length < min || raw.length > max) return null;
  const seen = new Set<string>();
  const out: T[] = [];
  for (const item of raw) {
    if (typeof item !== "string" || !check(item) || seen.has(item)) return null;
    seen.add(item);
    out.push(item);
  }
  return out;
}

function decodeFacts(raw: unknown, strict: boolean): DecodeResult<BusFacts> {
  if (!isPlainRecord(raw)) return { ok: false, error: "facts must be an object" };
  if (strict) {
    for (const key of Object.keys(raw)) {
      if (!FACT_KEYS.has(key)) return { ok: false, error: `undeclared fact key: ${key}` };
    }
  }
  const out: Record<string, unknown> = {};
  if (raw.state_type !== undefined) {
    if (!inList(LINEAR_STATE_TYPES, raw.state_type)) return { ok: false, error: "invalid facts.state_type" };
    out.state_type = raw.state_type;
  }
  if (raw.from_state_type !== undefined) {
    if (!inList(LINEAR_STATE_TYPES, raw.from_state_type)) return { ok: false, error: "invalid facts.from_state_type" };
    out.from_state_type = raw.from_state_type;
  }
  if (raw.changed !== undefined) {
    const arr = decodeUniqueStringArray(raw.changed, 0, LINEAR_CHANGED_FIELDS.length, (v): v is LinearChangedField =>
      inList(LINEAR_CHANGED_FIELDS, v),
    );
    if (arr === null) return { ok: false, error: "invalid facts.changed" };
    out.changed = arr;
  }
  if (raw.priority !== undefined) {
    if (typeof raw.priority !== "number" || !Number.isInteger(raw.priority) || raw.priority < 0 || raw.priority > 4) {
      return { ok: false, error: "invalid facts.priority" };
    }
    out.priority = raw.priority;
  }
  if (raw.merged !== undefined) {
    if (typeof raw.merged !== "boolean") return { ok: false, error: "invalid facts.merged" };
    out.merged = raw.merged;
  }
  if (raw.draft !== undefined) {
    if (typeof raw.draft !== "boolean") return { ok: false, error: "invalid facts.draft" };
    out.draft = raw.draft;
  }
  if (raw.head_sha !== undefined) {
    if (typeof raw.head_sha !== "string" || !HEAD_SHA_RE.test(raw.head_sha)) return { ok: false, error: "invalid facts.head_sha" };
    out.head_sha = raw.head_sha;
  }
  if (raw.status !== undefined) {
    if (!inList(GH_STATUSES, raw.status)) return { ok: false, error: "invalid facts.status" };
    out.status = raw.status;
  }
  if (raw.conclusion !== undefined) {
    if (!inList(GH_CONCLUSIONS, raw.conclusion)) return { ok: false, error: "invalid facts.conclusion" };
    out.conclusion = raw.conclusion;
  }
  if (raw.review_state !== undefined) {
    if (!inList(GH_REVIEW_STATES, raw.review_state)) return { ok: false, error: "invalid facts.review_state" };
    out.review_state = raw.review_state;
  }
  if (raw.ask_id !== undefined) {
    if (typeof raw.ask_id !== "string" || !ULID_RE.test(raw.ask_id)) return { ok: false, error: "invalid facts.ask_id" };
    out.ask_id = raw.ask_id;
  }
  if (raw.option !== undefined) {
    if (typeof raw.option !== "string" || !OPTION_ID_RE.test(raw.option)) return { ok: false, error: "invalid facts.option" };
    out.option = raw.option;
  }
  if (raw.door !== undefined) {
    if (!inList(ASK_DOORS, raw.door)) return { ok: false, error: "invalid facts.door" };
    out.door = raw.door;
  }
  if (raw.blocking !== undefined) {
    if (typeof raw.blocking !== "boolean") return { ok: false, error: "invalid facts.blocking" };
    out.blocking = raw.blocking;
  }
  if (raw.via !== undefined) {
    if (!inList(ASK_VIAS, raw.via)) return { ok: false, error: "invalid facts.via" };
    out.via = raw.via;
  }
  if (raw.comment_kind !== undefined) {
    if (!inList(COMMENT_KINDS, raw.comment_kind)) return { ok: false, error: "invalid facts.comment_kind" };
    out.comment_kind = raw.comment_kind;
  }
  if (raw.gate_verdict !== undefined) {
    if (!inList(GATE_VERDICTS, raw.gate_verdict)) return { ok: false, error: "invalid facts.gate_verdict" };
    out.gate_verdict = raw.gate_verdict;
  }
  if (raw.rows !== undefined) {
    if (typeof raw.rows !== "number" || !Number.isInteger(raw.rows) || raw.rows < 0 || raw.rows > LOGFIRE_ROWS_MAX) {
      return { ok: false, error: "invalid facts.rows" };
    }
    out.rows = raw.rows;
  }
  if (raw.app !== undefined) {
    if (typeof raw.app !== "string" || !EXECUTOR_APP_ONLY_RE.test(raw.app)) return { ok: false, error: "invalid facts.app" };
    out.app = raw.app;
  }
  if (raw.event !== undefined) {
    if (typeof raw.event !== "string" || !EXECUTOR_EVENT_ONLY_RE.test(raw.event)) return { ok: false, error: "invalid facts.event" };
    out.event = raw.event;
  }
  if (raw.event_id !== undefined) {
    if (typeof raw.event_id !== "string" || !EXECUTOR_ID_RE.test(raw.event_id)) return { ok: false, error: "invalid facts.event_id" };
    out.event_id = raw.event_id;
  }
  if (raw.subscription_id !== undefined) {
    if (typeof raw.subscription_id !== "string" || !EXECUTOR_ID_RE.test(raw.subscription_id)) {
      return { ok: false, error: "invalid facts.subscription_id" };
    }
    out.subscription_id = raw.subscription_id;
  }
  if (raw.label_ids !== undefined) {
    const arr = decodeUniqueStringArray(raw.label_ids, 1, LINEAR_LABEL_IDS_MAX, (v): v is string => LINEAR_LABEL_ID_RE.test(v));
    if (arr === null) return { ok: false, error: "invalid facts.label_ids" };
    out.label_ids = arr;
  }
  return { ok: true, value: out as BusFacts };
}

function decodeEnvelopeInternal(raw: unknown, strict: boolean): DecodeResult<BusEnvelope> {
  if (!isPlainRecord(raw)) return { ok: false, error: "envelope must be an object" };
  if (strict) {
    for (const key of Object.keys(raw)) {
      if (!ENVELOPE_KEYS.has(key)) return { ok: false, error: `undeclared envelope key: ${key}` };
    }
  }
  if (raw.envelope !== BUS_ENVELOPE_SCHEMA) return { ok: false, error: "invalid envelope version" };
  if (!inList(BUS_TYPES, raw.type)) return { ok: false, error: "invalid type" };
  const allowedActions = BUS_ACTIONS[raw.type] as readonly string[];
  if (typeof raw.action !== "string" || !allowedActions.includes(raw.action)) {
    return { ok: false, error: "invalid action for type" };
  }
  const subjects = decodeUniqueStringArray(raw.subjects, 1, SUBJECTS_MAX, (v): v is string => parseSubject(v) !== null);
  if (subjects === null) return { ok: false, error: "invalid subjects" };
  if (typeof raw.actor !== "string" || !ACTOR_REF_RE.test(raw.actor)) return { ok: false, error: "invalid actor" };
  if (!inList(ACTOR_TRUST, raw.actor_trust)) return { ok: false, error: "invalid actor_trust" };
  if (typeof raw.url !== "string" || raw.url.length > 512 || !BUS_URL_RE.test(raw.url)) return { ok: false, error: "invalid url" };
  if (typeof raw.occurred_at !== "string" || !ISO_UTC_DATETIME.test(raw.occurred_at)) {
    return { ok: false, error: "invalid occurred_at" };
  }
  if (typeof raw.delivery_id !== "string" || !DELIVERY_ID_RE.test(raw.delivery_id)) {
    return { ok: false, error: "invalid delivery_id" };
  }
  const facts = decodeFacts(raw.facts, strict);
  if (!facts.ok) return facts;
  return {
    ok: true,
    value: {
      envelope: BUS_ENVELOPE_SCHEMA,
      type: raw.type,
      action: raw.action as BusAction,
      subjects,
      actor: raw.actor,
      actor_trust: raw.actor_trust,
      url: raw.url,
      occurred_at: raw.occurred_at,
      delivery_id: raw.delivery_id,
      facts: facts.value,
    },
  };
}

/** Strict decoder for emitters/verifiers: refuses any undeclared key at any depth. */
export function decodeBusEnvelope(raw: unknown): DecodeResult<BusEnvelope> {
  return decodeEnvelopeInternal(raw, true);
}

/** Tolerant decoder for forward-compatible readers: strips unknown optional facts. */
export function readBusEnvelope(raw: unknown): DecodeResult<BusEnvelope> {
  return decodeEnvelopeInternal(raw, false);
}
