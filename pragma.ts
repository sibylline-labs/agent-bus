/**
 * The architecture rules for this repository. Every package here is a library or an example:
 * it deploys nothing, so it owns no domain object and no store.
 */
import { defineArchetype, defineEstate } from "@sibylline-labs/pragma";

export const Library = defineArchetype("Library", {
  summary: "A published package under `packages/`. It deploys nothing, so it owns no domain object and no store.",
  graph: { owns: "none" },
  overrides: { mode: "deny" },
});

export default defineEstate({ name: "agent-bus", archetypes: [Library] });
