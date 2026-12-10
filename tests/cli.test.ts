import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { existsSync, mkdirSync, rmSync } from "node:fs";
import { join, resolve } from "node:path";

const REPO_ROOT = resolve(import.meta.dir, "..");
const CLI_PATH = join(REPO_ROOT, "packages/agent-bus/src/cli.ts");

function runCli(args: readonly string[], envOverrides: Record<string, string | undefined> = {}) {
  const env: Record<string, string> = {};
  for (const [k, v] of Object.entries(process.env)) {
    if (v !== undefined) env[k] = v;
  }
  delete env.AGENT_BUS_TOKEN;
  delete env.EXECUTOR_WEBHOOK_SECRET;
  delete env.EXECUTOR_TOKEN;
  for (const [k, v] of Object.entries(envOverrides)) {
    if (v === undefined) delete env[k];
    else env[k] = v;
  }
  const proc = Bun.spawnSync(["bun", CLI_PATH, ...args], {
    cwd: REPO_ROOT,
    env,
    stdout: "pipe",
    stderr: "pipe",
  });
  return {
    exitCode: proc.exitCode,
    stdout: proc.stdout.toString("utf8"),
    stderr: proc.stderr.toString("utf8"),
  };
}

describe("agent-bus CLI subcommand --help and obl_ token guard", () => {
  const scratchDir = join(REPO_ROOT, "data/scratch/test-cli");

  beforeAll(() => {
    rmSync(scratchDir, { recursive: true, force: true });
    mkdirSync(scratchDir, { recursive: true });
  });

  afterAll(() => {
    rmSync(scratchDir, { recursive: true, force: true });
  });

  // admits: boundary-io: invoking the real CLI binary with --help, -h, and `help <subcommand>` across listen, verify-webhook, and renew proves strict parseArgs accepts help flags and exits 0 without requiring secrets.
  it("prints usage and exits 0 for --help, -h, and help <subcommand> on listen, verify-webhook, and renew", () => {
    const subcommands = ["listen", "verify-webhook", "renew"] as const;
    for (const sub of subcommands) {
      for (const argv of [
        [sub, "--help"],
        [sub, "-h"],
        ["help", sub],
      ]) {
        const res = runCli(argv);
        expect(res.exitCode).toBe(0);
        expect(res.stdout).toContain(`Usage: agent-bus ${sub}`);
        expect(res.stderr).toBe("");
      }
    }

    const top = runCli(["--help"]);
    expect(top.exitCode).toBe(0);
    expect(top.stdout).toContain("Usage: agent-bus <command>");
    expect(top.stdout).toContain("sib_");
  });

  // admits: boundary-io: invoking `agent-bus listen` with an obl_ channel lease must exit 1 immediately with an actionable message before opening storage or sockets, never printing the token value.
  it("fails fast in `agent-bus listen` when AGENT_BUS_TOKEN starts with obl_ without leaking the token or writing a cursor file", () => {
    const leaseToken = ["obl", "01J00000000000000000000001", "Z".repeat(43)].join("_");
    const cursorPath = join(scratchDir, "should-not-exist", "cursor.json");

    const res = runCli(["listen", "--url", "http://127.0.0.1:1", "--store", cursorPath], {
      AGENT_BUS_TOKEN: leaseToken,
    });
    expect(res.exitCode).toBe(1);
    expect(res.stdout).toBe("");
    expect(res.stderr).toContain("obl_");
    expect(res.stderr).toContain("channel-only");
    expect(res.stderr).toContain("sib_");
    expect(res.stderr).not.toContain(leaseToken);
    expect(res.stderr).not.toContain("Z".repeat(16));
    expect(existsSync(cursorPath)).toBe(false);
  });
});
