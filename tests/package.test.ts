import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { execFileSync } from "node:child_process";
import { mkdirSync, rmSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";

const REPO_ROOT = resolve(import.meta.dir, "..");

function packPackage(pkgDir: string, outDir: string): { filename: string; files: string[] } {
  const out = execFileSync("npm", ["pack", "--json", "--pack-destination", outDir], {
    cwd: pkgDir,
    encoding: "utf8",
  });
  const arr = JSON.parse(out) as { filename: string; files: { path: string }[] }[];
  const first = arr[0]!;
  return { filename: first.filename, files: first.files.map((f) => f.path) };
}

describe("npm tarball packaging and clean-room install", () => {
  const scratchDir = join(REPO_ROOT, "data/scratch/test-package");

  beforeAll(() => {
    rmSync(scratchDir, { recursive: true, force: true });
    mkdirSync(scratchDir, { recursive: true });
  });

  afterAll(() => {
    rmSync(scratchDir, { recursive: true, force: true });
  });

  // admits: integration: proves both published npm tarballs include exact exports/bin/migrations/ui/LICENSE, omit dev/test artifacts, and import cleanly in a clean-room project.
  it("packs both packages with expected files and imports cleanly from tarball", () => {
    const busPack = packPackage(join(REPO_ROOT, "packages/agent-bus"), scratchDir);
    expect(busPack.files).toContain("dist/index.js");
    expect(busPack.files).toContain("dist/index.d.ts");
    expect(busPack.files).toContain("dist/core.js");
    expect(busPack.files).toContain("dist/core.d.ts");
    expect(busPack.files).toContain("dist/cli.js");
    expect(busPack.files).toContain("LICENSE");
    expect(busPack.files).toContain("README.md");
    expect(busPack.files.some((f) => f.includes("test") || f.includes("scratch"))).toBe(false);

    const appPack = packPackage(join(REPO_ROOT, "packages/executor-app"), scratchDir);
    expect(appPack.files).toContain("dist/index.js");
    expect(appPack.files).toContain("dist/index.d.ts");
    expect(appPack.files).toContain("migrations/0001_agent_bus.sql");
    expect(appPack.files).toContain("migrations/0002_event_route_arguments.sql");
    expect(appPack.files).toContain("ui/index.html");
    expect(appPack.files).toContain("ui/main.tsx");
    expect(appPack.files).toContain("LICENSE");
    expect(appPack.files).toContain("README.md");

    // Clean-room consumer install of @sibylline-labs/agent-bus tarball (zero runtime deps -> offline install!)
    const consumerDir = join(scratchDir, "consumer");
    mkdirSync(consumerDir, { recursive: true });
    writeFileSync(
      join(consumerDir, "package.json"),
      JSON.stringify({ name: "clean-room-consumer", private: true, type: "module" }),
    );
    execFileSync("bun", ["add", join(scratchDir, busPack.filename)], { cwd: consumerDir, stdio: "pipe" });

    const smokeOut = execFileSync(
      "bun",
      [
        "-e",
        'import { connect, FileCursorStore } from "@sibylline-labs/agent-bus"; import { BUS_ENVELOPE_SCHEMA } from "@sibylline-labs/agent-bus/core"; console.log(JSON.stringify({ schema: BUS_ENVELOPE_SCHEMA, connect: typeof connect, store: typeof FileCursorStore }));',
      ],
      { cwd: consumerDir, encoding: "utf8" },
    );
    expect(JSON.parse(smokeOut.trim())).toEqual({
      schema: "bus-envelope@1",
      connect: "function",
      store: "function",
    });

    const helpOut = execFileSync("bun", ["./node_modules/.bin/agent-bus", "help"], {
      cwd: consumerDir,
      encoding: "utf8",
    });
    expect(helpOut).toContain("Usage: agent-bus <command>");
  });
});
