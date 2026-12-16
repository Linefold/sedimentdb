// The benchmark dataset: issue-tracker documents, generated deterministically from a seed so every engine, every run and
// every machine sees the same data and the same queries. Shared by the benchmarks and examples/issue-tracker.

export interface Issue {
  id: string;            // uuid
  title: string;         // 4–9 words
  description: string;   // 20–80 words
  team: string;          // 8 teams
  status: string;        // 6 statuses
  priority: number;      // 0 (none) – 4 (low)
  assignee: string | null;
  labels: string[];      // 0–3 of 20
  estimate: number | null;
  createdAt: string;     // ISO 8601, UTC
  updatedAt: string;     // ≥ createdAt
  comments: number;
}

export const TEAMS = ["ENG", "WEB", "IOS", "AND", "API", "OPS", "DES", "GRO"];
export const STATUSES = ["backlog", "todo", "in_progress", "in_review", "done", "canceled"];
export const LABELS = ["bug", "feature", "perf", "security", "ux", "docs", "infra", "billing", "auth", "search", "sync",
  "mobile", "desktop", "api", "onboarding", "data", "a11y", "i18n", "tech-debt", "customer"];
export const ASSIGNEES = Array.from({ length: 50 }, (_, i) => `user${String(i + 1).padStart(2, "0")}`);

/** mulberry32: small, fast, deterministic. */
export function rng(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

// A vocabulary with a Zipf-like frequency: a few very common words, a long tail of rare ones, so text queries range from
// "matches a third of the data" to "matches a handful".
const COMMON = ["the", "a", "fix", "login", "page", "error", "when", "user", "add", "update", "crash", "slow", "search",
  "button", "sync", "list", "settings", "dark", "mode", "export", "import", "email", "notification", "upload", "file",
  "payment", "invoice", "report", "filter", "sort", "editor", "comment", "mobile", "offline", "cache", "token", "session"];
function syllableWords(n: number, r: () => number): string[] {
  const on = ["b", "c", "d", "f", "g", "k", "l", "m", "n", "p", "r", "s", "t", "v", "z", "br", "ch", "st", "tr", "pl"];
  const nu = ["a", "e", "i", "o", "u", "ai", "ea", "ou"];
  const out = new Set<string>();
  while (out.size < n) {
    const k = 2 + Math.floor(r() * 2);
    let w = "";
    for (let i = 0; i < k; i++) w += on[Math.floor(r() * on.length)]! + nu[Math.floor(r() * nu.length)]!;
    out.add(w);
  }
  return [...out];
}
const VOCAB_RNG = rng(7);
export const VOCABULARY = [...COMMON, ...syllableWords(3000, VOCAB_RNG)];
const pickWord = (r: () => number) => VOCABULARY[Math.min(VOCABULARY.length - 1, Math.floor(Math.pow(r(), 2.2) * VOCABULARY.length))]!;
const words = (r: () => number, min: number, max: number) => Array.from({ length: min + Math.floor(r() * (max - min + 1)) }, () => pickWord(r)).join(" ");

function uuid(r: () => number): string {
  const h = Array.from({ length: 32 }, () => Math.floor(r() * 16).toString(16)).join("");
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-4${h.slice(13, 16)}-a${h.slice(17, 20)}-${h.slice(20, 32)}`;
}

const START = Date.UTC(2023, 0, 1), SPAN = 3 * 365 * 86_400_000;

/** The `n` documents of a dataset, in a stable order. */
export function issues(n: number, seed = 1): Issue[] {
  const r = rng(seed), out: Issue[] = new Array(n);
  for (let i = 0; i < n; i++) {
    const created = START + Math.floor(r() * SPAN);
    const updated = created + Math.floor(r() * 90 * 86_400_000);
    const nl = Math.floor(r() * 4);
    const labels = [...new Set(Array.from({ length: nl }, () => LABELS[Math.floor(r() * LABELS.length)]!))];
    out[i] = {
      id: uuid(r),
      title: words(r, 4, 9),
      description: words(r, 20, 80),
      team: TEAMS[Math.floor(Math.pow(r(), 1.5) * TEAMS.length)]!,
      status: STATUSES[Math.floor(r() * STATUSES.length)]!,
      priority: Math.floor(r() * 5),
      assignee: r() < 0.15 ? null : ASSIGNEES[Math.floor(r() * ASSIGNEES.length)]!,
      labels,
      estimate: r() < 0.3 ? null : [1, 2, 3, 5, 8][Math.floor(r() * 5)]!,
      createdAt: new Date(created).toISOString(),
      updatedAt: new Date(updated).toISOString(),
      comments: Math.floor(Math.pow(r(), 3) * 60),
    };
  }
  return out;
}

/** Query parameters for the timed operations, also deterministic. */
export function queries(docs: Issue[], count: number, seed = 99) {
  const r = rng(seed), pick = <T>(a: readonly T[]) => a[Math.floor(r() * a.length)]!;
  return Array.from({ length: count }, () => ({
    id: pick(docs).id,
    team: pick(TEAMS),
    statuses: [pick(STATUSES), pick(STATUSES)],
    label: pick(LABELS),
    text: `${pick(COMMON.slice(2))} ${pick(COMMON.slice(2))}`,
    from: new Date(START + Math.floor(r() * SPAN * 0.8)).toISOString(),
    days: 7 + Math.floor(r() * 60),
  }));
}

/** The schema of an issues index in sedimentdb. */
export const SEDIMENT_SCHEMA = {
  issues: {
    key: { type: "uuid" },
    fields: {
      title: { type: "string", index: { type: "text", analyzer: "standard" } },
      description: { type: "string", index: { type: "text", analyzer: "standard" } },
      team: { type: "string", index: { range: true, sort: true } },
      status: { type: "string", index: { sort: true } },
      priority: { type: "i64", index: { range: true, sort: true } },
      assignee: { type: "string", nullable: true },
      labels: { type: "string" },
      estimate: { type: "f64", nullable: true, index: false },
      createdAt: { type: "datetime", format: "iso8601", index: { range: true, sort: true } },
      updatedAt: { type: "datetime", format: "iso8601", index: { range: true, sort: true } },
      comments: { type: "u64", index: { range: true, sort: true } },
    },
  },
} as const;
