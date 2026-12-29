/** How `eris` runs this repo. `eris` reads it as text, so every value is a literal. Architecture is in `pragma.ts`. */
export default {
  kind: "root",
  service: "agent-bus",
  repo: { github: "agent-bus" },
  discover: { language: "typescript", paths: ["packages"] },
  ci: {
    local: {
      command: "bun run ci",
      gates: {
        build: "bun run build",
        typecheck: "bun run typecheck",
        "pragma-lint": "bun run lint:pragma",
        "lint-scrub": "bun run lint:scrub",
        "test-unit": "bun run test:unit",
        "test-e2e": "bun run test:e2e",
        "test-node": "bun run test:node",
        "test-package": "bun run test:package",
      },
    },
  },
};
