/**
 * Unified CI pipeline: `bun scripts/ci.ts [--all | --only <gate,...> | --skip <gate,...> | --list | --help]`.
 *
 * Runs `build` first as a prerequisite, then light gates in parallel, then heavy/mutating gates serially.
 * Leaves `dist/` built for release artifact upload. Fails if any gate fails or leaves the working tree dirtier.
 */
import { spawnSync } from "node:child_process";
import { readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";

type Env = Record<string, string | undefined>;

interface GateOutput {
  readonly exitCode: number;
  readonly text: string;
}

interface Context {
  readonly root: string;
  readonly env: Env;
}

async function run(ctx: Context, cmd: readonly string[], cwd = ctx.root): Promise<GateOutput> {
  try {
    const proc = Bun.spawn([...cmd], {
      cwd,
      env: { ...ctx.env, NO_COLOR: "1" },
      stdout: "pipe",
      stderr: "pipe",
    });
    const [stdout, stderr, exitCode] = await Promise.all([
      new Response(proc.stdout).text(),
      new Response(proc.stderr).text(),
      proc.exited,
    ]);
    return { exitCode, text: stdout + stderr };
  } catch (error) {
    return { exitCode: 127, text: `${cmd[0]}: not runnable (${error instanceof Error ? error.message : String(error)})\n` };
  }
}

async function runChain(ctx: Context, steps: ReadonlyArray<{ cmd: readonly string[]; cwd?: string }>): Promise<GateOutput> {
  let text = "";
  for (const step of steps) {
    const out = await run(ctx, step.cmd, step.cwd ?? ctx.root);
    text += out.text;
    if (out.exitCode !== 0) return { exitCode: out.exitCode, text };
  }
  return { exitCode: 0, text };
}

const PUBLISH_PACKAGES = ["packages/agent-bus", "packages/executor-app"] as const;

async function runNpmPack(ctx: Context): Promise<GateOutput> {
  const version = `0.0.0-ci.${ctx.env.GITHUB_RUN_ID || "0"}`;
  const originals = new Map<string, string>();
  let text = "";
  let exitCode = 0;
  try {
    for (const pkgDir of PUBLISH_PACKAGES) {
      const cwd = join(ctx.root, pkgDir);
      const manifestPath = join(cwd, "package.json");
      originals.set(manifestPath, readFileSync(manifestPath, "utf8"));
      const step = await runChain(ctx, [
        { cmd: ["npm", "pkg", "set", `version=${version}`, "--ignore-scripts"], cwd },
        { cmd: ["npm", "publish", "--dry-run", "--ignore-scripts", "--tag", "ci-dry-run"], cwd },
      ]);
      text += step.text;
      if (step.exitCode !== 0) {
        exitCode = step.exitCode;
        break;
      }
    }
  } finally {
    for (const [manifestPath, content] of originals) writeFileSync(manifestPath, content);
  }
  if (exitCode !== 0) return { exitCode, text };
  const verify = await run(ctx, [process.execPath, "run", "test:package"]);
  return { exitCode: verify.exitCode, text: text + verify.text };
}

const GATES = {
  build: (ctx) => run(ctx, [process.execPath, "run", "build"]),
  typecheck: (ctx) => run(ctx, [process.execPath, "run", "typecheck"]),
  pragma: (ctx) => run(ctx, [process.execPath, "run", "lint:pragma"]),
  scrub: (ctx) => run(ctx, [process.execPath, "run", "lint:scrub"]),
  "test-unit": (ctx) => run(ctx, [process.execPath, "run", "test:unit"]),
  "test-e2e": (ctx) => run(ctx, [process.execPath, "run", "test:e2e"]),
  "test-node": (ctx) => run(ctx, [process.execPath, "run", "test:node"]),
  example: (ctx) => run(ctx, [process.execPath, "run", "test:example"]),
  "npm-pack": (ctx) => runNpmPack(ctx),
} satisfies Record<string, (ctx: Context) => Promise<GateOutput>>;

type CiGateName = keyof typeof GATES;
const ALL_CI_GATES = Object.keys(GATES) as readonly CiGateName[];
const PREREQ: readonly CiGateName[] = ["build"];
const SERIAL: readonly CiGateName[] = ["test-unit", "test-e2e", "example", "npm-pack"];

type ParsedCiArgs =
  | { readonly ok: true; readonly kind: "run"; readonly gates: readonly CiGateName[] }
  | { readonly ok: true; readonly kind: "list" }
  | { readonly ok: true; readonly kind: "help" }
  | { readonly ok: false; readonly error: string };

const USAGE = "usage: bun scripts/ci.ts [--all | --only <gate,...> | --skip <gate,...> | --list | --help]";

function parseCiArgs(argv: readonly string[]): ParsedCiArgs {
  if (argv.length === 1 && (argv[0] === "--help" || argv[0] === "-h")) return { ok: true, kind: "help" };
  if (argv.length === 1 && argv[0] === "--list") return { ok: true, kind: "list" };
  if (argv.length === 0 || (argv.length === 1 && argv[0] === "--all")) {
    return { ok: true, kind: "run", gates: ALL_CI_GATES };
  }
  const [flag, value, ...rest] = argv.length === 1 ? (argv[0] ?? "").split(/=(.*)/s, 2) : argv;
  if ((flag !== "--only" && flag !== "--skip") || !value || rest.length > 0) return { ok: false, error: USAGE };
  const names = value.split(",").map((name) => name.trim());
  const unknown = names.filter((name) => !(ALL_CI_GATES as readonly string[]).includes(name));
  if (unknown.length > 0) {
    return {
      ok: false,
      error: `unknown gate ${unknown.map((name) => `'${name}'`).join(", ")} (expected: ${ALL_CI_GATES.join(", ")})`,
    };
  }
  const include = flag === "--only";
  const gates = ALL_CI_GATES.filter((gate) => names.includes(gate) === include);
  return gates.length > 0 ? { ok: true, kind: "run", gates } : { ok: false, error: "no gate left to run" };
}

const gitStatus = (root: string): string =>
  spawnSync("git", ["status", "--porcelain", "-uall"], { cwd: root, encoding: "utf8" }).stdout;

async function runPipeline(gates: readonly CiGateName[], ctx: Context): Promise<number> {
  const before = gitStatus(ctx.root);
  const started = performance.now();
  const failed: CiGateName[] = [];
  const seconds = (since: number): string => `${((performance.now() - since) / 1000).toFixed(2)}s`;
  const runGate = async (gate: CiGateName): Promise<void> => {
    const start = performance.now();
    const { exitCode, text } = await GATES[gate](ctx);
    if (exitCode !== 0) failed.push(gate);
    console.log(`\n━━━ ${gate} (${exitCode === 0 ? "pass" : `FAIL exit=${exitCode}`}, ${seconds(start)})\n${text.trimEnd()}`);
  };

  for (const gate of gates.filter((g) => PREREQ.includes(g))) await runGate(gate);
  const rest = gates.filter((g) => !PREREQ.includes(g));
  await Promise.all(rest.filter((g) => !SERIAL.includes(g)).map(runGate));
  for (const gate of rest.filter((g) => SERIAL.includes(g))) await runGate(gate);

  const after = gitStatus(ctx.root);
  const dirtied = after !== before;
  if (dirtied) console.log(`\nci: a gate changed the working tree:\n${after.trimEnd()}`);
  const notRun = ALL_CI_GATES.filter((gate) => !gates.includes(gate));
  if (notRun.length > 0) console.log(`\nci: not run: ${notRun.join(", ")}`);
  const ok = failed.length === 0 && !dirtied;
  console.log(
    `\nci: ${ok ? "PASSED" : "FAILED"} (${gates.length} gate(s) in ${seconds(started)}${failed.length > 0 ? `; failed: ${failed.join(", ")}` : ""})`,
  );
  return ok ? 0 : 1;
}

async function main(argv: readonly string[]): Promise<number> {
  const parsed = parseCiArgs(argv);
  if (!parsed.ok) {
    console.error(`ci: ${parsed.error}`);
    return 2;
  }
  if (parsed.kind === "help") {
    console.log(`${USAGE}\n\ngates: ${ALL_CI_GATES.join(", ")}`);
    return 0;
  }
  if (parsed.kind === "list") {
    for (const gate of ALL_CI_GATES) console.log(gate);
    return 0;
  }
  return runPipeline(parsed.gates, { root: join(import.meta.dir, ".."), env: process.env });
}

if (import.meta.main) process.exit(await main(process.argv.slice(2)));
