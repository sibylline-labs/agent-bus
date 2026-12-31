import { StrictMode, useEffect, useMemo } from "react";
import { createRoot } from "react-dom/client";
import { array } from "apps";
import { createAppClient, queryReference } from "apps/client";
import { useAppQuery } from "apps/react";
import type { GetBusConfigQuery, ListDeliveriesQuery, ListRoutesQuery } from "../src/index.js";
import { BusConfigView, DeliveryRecord, EventRouteRecord } from "../src/schema.js";
import { Badge } from "./components/badge.js";
import { Ledger, LedgerRow } from "./components/ledger-row.js";
import { MetricStrip } from "./components/metric-strip.js";
import { Status, type StatusTone } from "./components/status.js";
import "./style.css";

const CARD = "min-w-0 rounded-lg border border-hairline-strong bg-panel px-5 pt-5 pb-2";

const WHEN = new Intl.DateTimeFormat(undefined, { dateStyle: "medium", timeStyle: "short", hourCycle: "h23" });

function when(value: string): string {
  const at = new Date(value);
  return Number.isNaN(at.getTime()) ? value : WHEN.format(at);
}

function statusTone(status: string): StatusTone {
  if (status === "active" || status === "delivered" || status === "renewed") return "good";
  if (status === "queued") return "busy";
  return "bad";
}

export function AgentBusStatusApp() {
  const client = useMemo(() => createAppClient(), []);
  useEffect(
    () => () => {
      void client.dispose();
    },
    [client],
  );

  const configAtom = useMemo(
    () => client.queryAtom(queryReference<GetBusConfigQuery>("config.get"), {}, BusConfigView),
    [client],
  );
  const routesAtom = useMemo(
    () => client.queryAtom(queryReference<ListRoutesQuery>("routes.list"), { limit: 50 }, array(EventRouteRecord)),
    [client],
  );
  const deliveriesAtom = useMemo(
    () =>
      client.queryAtom(queryReference<ListDeliveriesQuery>("deliveries.list"), { limit: 30 }, array(DeliveryRecord)),
    [client],
  );

  const configState = useAppQuery(configAtom);
  const routesState = useAppQuery(routesAtom);
  const deliveriesState = useAppQuery(deliveriesAtom);

  const config = configState.data;
  const routes = routesState.data ?? [];
  const deliveries = deliveriesState.data ?? [];
  const activeCount = routes.filter((r) => r.status === "active").length;

  return (
    <main className="mx-auto grid max-w-5xl gap-6 px-5 pt-6 pb-12">
      <header className="flex flex-wrap items-center justify-between gap-4">
        <div className="min-w-0">
          <h1 className="type-h2">Agent Bus for Executor</h1>
          <p className="mt-3 type-ui text-ink-2">
            Sleep-proof MCP Events routing, 7-day subscription renewal, and live agent wake deliveries.
          </p>
        </div>
        <Status tone={config?.hasWebhookSecret ? "good" : "ask"} live>
          {config?.hasWebhookSecret ? "Webhook Armed" : "Configure Webhook"}
        </Status>
      </header>

      <MetricStrip
        metrics={[
          { label: "Active Routes", value: String(activeCount) },
          { label: "Recent Deliveries", value: String(deliveries.length) },
        ]}
      />

      <Ledger>
        <LedgerRow label="Olympus API" figure>
          {config?.olympusUrl ?? "Loading..."}
        </LedgerRow>
      </Ledger>

      <section className="grid gap-3">
        <h2 className="type-h3">Routed Executor MCP Events</h2>
        {routes.length === 0 ? (
          <p className="type-note text-ink-3">
            No event routes yet. Call routes.subscribe to bridge an Executor event onto Olympus Bus.
          </p>
        ) : (
          routes.map((row) => (
            <article key={row.routeKey} className={CARD}>
              <div className="flex flex-wrap items-center justify-between gap-3 pb-2">
                <h3 className="type-money min-w-0 [overflow-wrap:anywhere]">{row.eventName}</h3>
                <Status tone={statusTone(row.status)}>{row.status}</Status>
              </div>
              <Ledger>
                <LedgerRow label="Subscription ID" figure>
                  {row.subscriptionId}
                </LedgerRow>
                <LedgerRow label="Refresh Before" figure>
                  {when(row.refreshBefore)}
                </LedgerRow>
                <LedgerRow label="Expires At" figure>
                  {when(row.expiresAt)}
                </LedgerRow>
              </Ledger>
            </article>
          ))
        )}
      </section>

      <section className="grid gap-3">
        <h2 className="type-h3">Recent Wakes &amp; Renewals</h2>
        {deliveries.length === 0 ? (
          <p className="type-note text-ink-3">No wake or renewal deliveries recorded yet.</p>
        ) : (
          deliveries.map((row) => (
            <article key={row.id} className={CARD}>
              <div className="flex flex-wrap items-center justify-between gap-3 pb-2">
                <div className="flex min-w-0 flex-wrap items-center gap-2">
                  <Badge>{row.kind}</Badge>
                  <h3 className="type-money min-w-0 [overflow-wrap:anywhere]">{row.target}</h3>
                </div>
                <Status tone={statusTone(row.status)}>{row.status}</Status>
              </div>
              <Ledger>
                <LedgerRow label="Detail" className="flex-col items-start [&_dd]:ml-0 [&_dd]:max-w-none [&_dd]:text-left">{row.detail}</LedgerRow>
                <LedgerRow label="Created At" figure>
                  {when(row.createdAt)}
                </LedgerRow>
              </Ledger>
            </article>
          ))
        )}
      </section>
    </main>
  );
}

const rootEl = typeof document !== "undefined" ? document.getElementById("root") : null;
if (rootEl) {
  createRoot(rootEl).render(
    <StrictMode>
      <AgentBusStatusApp />
    </StrictMode>,
  );
}
