/**
 * scrub-check.ts — verify the public repository tree and history contain no
 * private organization references, internal hosts, secret-store paths, personal
 * emails, tracker labels, external commit SHAs, or leaked token literals.
 *
 *   bun scripts/scrub-check.ts             scan the working tree
 *   bun scripts/scrub-check.ts --history   also scan every blob and commit message from HEAD
 */

import { spawnSync } from "node:child_process";
import { existsSync, lstatSync, readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { parseArgs } from "node:util";

const SELF = "scripts/scrub-check.ts";
const PATTERN_FILES = new Set([SELF]);
const CONTACT_FILES = new Set([
  "README.md",
  "CONTRIBUTING.md",
  "SECURITY.md",
  "packages/agent-bus/README.md",
  "packages/executor-app/README.md",
]);
const LICENCE_FILES = new Set([
  "LICENSE",
  "packages/agent-bus/LICENSE",
  "packages/executor-app/LICENSE",
]);
const PUBLIC_HOSTS = new Set(["api.sibylline.group", "docs.sibylline.group", "dash.sibylline.group"]);
const CONTACT_ADDRESSES = new Set(["security@sibylline.group", "support@sibylline.group"]);
const SKIP = new Set(["bun.lock"]);

const EXAMPLE_DOMAIN = /(^|\.)(example\.(com|org|net)|example|test|invalid|localhost)$/i;
const STANDARD_PREFIXES = new Set(["ABC", "RFC", "UTF", "SHA", "ISO", "CVE", "CWE", "CLI", "API", "URL", "URI", "MIT", "MCP", "TTL", "HMAC", "OIDC", "HTTP"]);

export type KnownShas = ReadonlySet<string>;

type Rule = {
  id: string;
  re: RegExp;
  allow?: (match: RegExpExecArray, path: string, line: string, known: KnownShas) => boolean;
};

const RULES: Rule[] = [
  {
    id: "private-org",
    re: /sibylline/gi,
    allow: (m, path, line) => {
      const rest = line.slice(m.index + m[0].length);
      if (/^-labs\b/i.test(rest)) return true;
      if (/^-labs\w/i.test(rest)) return path === "";
      if (/^\.group\b/i.test(rest)) {
        const host = /[\w.-]*$/.exec(line.slice(0, m.index))![0] + m[0] + ".group";
        return CONTACT_FILES.has(path) || PUBLIC_HOSTS.has(host.toLowerCase());
      }
      if (/^ labs\b/i.test(rest)) return LICENCE_FILES.has(path) || CONTACT_FILES.has(path);
      return false;
    },
  },
  {
    id: "internal-tool-or-repo",
    re: /\b(?:sibylline-advisory|eris-internal|agentic-harness|pantheon-contracts|workers-monorepo|hephaestus|demeter|iasion|minerva|sumvin)\b/gi,
  },
  { id: "tracker-workspace", re: /linear\.app\/sibylline/gi },
  { id: "internal-host", re: /\.svc\.cluster\.local|workers\.dev|\.run\.app\b|\.cloudfunctions\.net|\.appspot\.com/gi },
  { id: "bucket-path", re: /\b(gs|s3):\/\//gi },
  {
    id: "secret-store-path",
    re: /projects\/[^/\s]+\/secrets|secretmanager\.googleapis|gcloud secrets|keyRings\/|cryptoKeys\/|vault:\/\/|secret\/data\//gi,
  },
  {
    id: "email",
    re: /[A-Za-z0-9._%+-]+@((?:[A-Za-z0-9-]+\.)+[A-Za-z]{2,})\b/g,
    allow: (m, path) => {
      const [whole, domain] = m;
      if (whole.startsWith("git@")) return true;
      if (EXAMPLE_DOMAIN.test(domain!)) return true;
      return CONTACT_ADDRESSES.has(whole.toLowerCase()) && CONTACT_FILES.has(path);
    },
  },
  {
    id: "tracker-label",
    re: /\b([A-Z]{2,6})-\d+\b/g,
    allow: (m) => STANDARD_PREFIXES.has(m[1]!),
  },
  { id: "requirements-label", re: /\bPRD-[A-Z0-9]/g },
  { id: "private-plan", re: /\bthoughts\/|\bdispatch prompt|\btask handoff/gi },
  {
    id: "token-shaped",
    re: new RegExp(
      [
        String.raw`\bgh[pousr]_[A-Za-z0-9]{36,}`,
        String.raw`\bgithub_pat_[A-Za-z0-9_]{22,}`,
        String.raw`\b(?:AKIA|ASIA)[0-9A-Z]{16}\b`,
        String.raw`aws_secret_access_key\W{1,4}[A-Za-z0-9/+]{40}\b`,
        String.raw`\bxox[baprs]-[0-9A-Za-z-]{10,}`,
        String.raw`\b[sr]k_(?:live|test)_[0-9A-Za-z]{10,}`,
        String.raw`\bsk-[A-Za-z0-9_-]{20,}`,
        String.raw`\bAIza[0-9A-Za-z_-]{35}`,
        String.raw`\beyJ[A-Za-z0-9_-]{10,}`,
        String.raw`-----BEGIN [A-Z ]*PRIVATE KEY-----`,
      ].join("|"),
      "g",
    ),
  },
];

export type Hit = { where: string; rule: string; text: string };

export function scan(path: string, text: string, opts: { where?: string; known?: KnownShas; skipBuiltins?: boolean } = {}): Hit[] {
  if (opts.skipBuiltins) return [];
  const { where = path, known = new Set<string>() } = opts;
  const hits: Hit[] = [];
  text.split("\n").forEach((line, i) => {
    const at = `${where}:${i + 1}`;
    for (const rule of RULES) {
      for (const m of line.matchAll(rule.re)) {
        if (!rule.allow?.(m as RegExpExecArray, path, line, known)) {
          hits.push({ where: at, rule: rule.id, text: line.trim() });
        }
      }
    }
  });
  return hits;
}

function git(...args: string[]): string {
  const r = spawnSync("git", args, { encoding: "utf8", maxBuffer: 1 << 30 });
  if (r.status !== 0) throw new Error(`git ${args.join(" ")}: ${r.stderr}`);
  return r.stdout;
}

function knownShas(): Set<string> {
  const known = new Set(git("rev-list", "HEAD").split("\n").filter(Boolean));
  const wfDir = ".github/workflows";
  if (existsSync(wfDir)) {
    for (const file of readdirSync(wfDir)) {
      const text = readFileSync(join(wfDir, file), "utf8");
      for (const m of text.matchAll(/uses:\s*[^@\s]+@([0-9a-f]{40})/g)) {
        if (m[1]) known.add(m[1]);
      }
    }
  }
  return known;
}

function collectWorkingFiles(): string[] {
  const raw = git("ls-files", "-co", "--exclude-standard", "-z");
  return raw.split("\0").filter((p) => p.length > 0 && !SKIP.has(p));
}

function main(): void {
  const { values } = parseArgs({
    args: process.argv.slice(2),
    options: { history: { type: "boolean", default: false } },
    strict: true,
  });

  const known = knownShas();
  const hits: Hit[] = [];

  for (const path of collectWorkingFiles()) {
    if (!existsSync(path)) continue;
    if (lstatSync(path).isSymbolicLink()) continue;
    const buf = readFileSync(path);
    if (buf.includes(0)) continue;
    hits.push(...scan(path, buf.toString("utf8"), { known, skipBuiltins: PATTERN_FILES.has(path) }));
  }

  if (values.history) {
    const commits = git("log", "--format=%H%x1f%B%x1e").split("\x1e").filter((s) => s.trim().length > 0);
    for (const entry of commits) {
      const [sha, msg = ""] = entry.split("\x1f");
      hits.push(...scan("", msg, { where: `commit ${sha?.trim().slice(0, 10)}`, known }));
    }
    const objects = git("rev-list", "--objects", "--all").split("\n").filter(Boolean);
    for (const line of objects) {
      const space = line.indexOf(" ");
      if (space === -1) continue;
      const oid = line.slice(0, space);
      const path = line.slice(space + 1);
      if (SKIP.has(path) || PATTERN_FILES.has(path)) continue;
      const type = git("cat-file", "-t", oid).trim();
      if (type !== "blob") continue;
      const r = spawnSync("git", ["cat-file", "blob", oid], { maxBuffer: 1 << 26 });
      if (r.status !== 0 || r.stdout.includes(0)) continue;
      hits.push(...scan(path, r.stdout.toString("utf8"), { where: `${oid.slice(0, 10)}:${path}`, known }));
    }
  }

  if (hits.length > 0) {
    for (const h of hits) {
      console.error(`${h.where}: [${h.rule}] ${h.text}`);
    }
    process.exit(1);
  }
  console.log("scrub-check: clean");
}

if (import.meta.main) main();
