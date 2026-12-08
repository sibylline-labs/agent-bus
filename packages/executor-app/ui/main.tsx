import { StrictMode, useEffect, useMemo } from "react";
import { createRoot } from "react-dom/client";
import { array } from "apps";
import { createAppClient, queryReference } from "apps/client";
import { useAppQuery } from "apps/react";
import type { GetBusConfigQuery, ListDeliveriesQuery, ListRoutesQuery } from "../src/index.js";
import { BusConfigView, DeliveryRecord, EventRouteRecord } from "../src/schema.js";
import "./style.css";

function badgeClass(status: string): string {
  if (status === "active" || status === "delivered" || status === "renewed") return "ab-badge ab-badge-ok";
  if (status === "queued") return "ab-badge ab-badge-warn";
  return "ab-badge ab-badge-err";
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
    <main className="ab-shell">
      <header className="ab-header">
        <div>
          <h1 className="ab-title">Agent Bus for Executor</h1>
          <p className="ab-subtitle">
            Sleep-proof MCP Events routing, 7-day subscription renewal, and live agent wake deliveries.
          </p>
        </div>
        <span className={config?.hasWebhookSecret ? "ab-badge ab-badge-ok" : "ab-badge ab-badge-warn"}>
          {config?.hasWebhookSecret ? "Webhook Armed" : "Configure Webhook"}
        </span>
      </header>

      <section className="ab-grid">
        <div className="ab-card">
          <div className="ab-card-label">Active Routes</div>
          <div className="ab-card-value">{activeCount}</div>
        </div>
        <div className="ab-card">
          <div className="ab-card-label">Recent Deliveries</div>
          <div className="ab-card-value">{deliveries.length}</div>
        </div>
        <div className="ab-card">
          <div className="ab-card-label">Olympus API</div>
          <div className="ab-mono" style={{ marginTop: 8 }}>
            {config?.olympusUrl ?? "Loading..."}
          </div>
        </div>
      </section>

      <section className="ab-section">
        <h2>Routed Executor MCP Events</h2>
        {routes.length === 0 ? (
          <p className="ab-empty">No event routes yet. Call routes.subscribe to bridge an Executor event onto Olympus Bus.</p>
        ) : (
          <table className="ab-table">
            <thead>
              <tr>
                <th>Event</th>
                <th>Status</th>
                <th>Subscription ID</th>
                <th>Refresh Before</th>
                <th>Expires At</th>
              </tr>
            </thead>
            <tbody>
              {routes.map((row) => (
                <tr key={row.routeKey}>
                  <td className="ab-mono">{row.eventName}</td>
                  <td>
                    <span className={badgeClass(row.status)}>{row.status}</span>
                  </td>
                  <td className="ab-mono">{row.subscriptionId}</td>
                  <td className="ab-mono">{row.refreshBefore}</td>
                  <td className="ab-mono">{row.expiresAt}</td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </section>

      <section className="ab-section">
        <h2>Recent Wakes &amp; Renewals</h2>
        {deliveries.length === 0 ? (
          <p className="ab-empty">No wake or renewal deliveries recorded yet.</p>
        ) : (
          <table className="ab-table">
            <thead>
              <tr>
                <th>Kind</th>
                <th>Target</th>
                <th>Status</th>
                <th>Detail</th>
                <th>Created At</th>
              </tr>
            </thead>
            <tbody>
              {deliveries.map((row) => (
                <tr key={row.id}>
                  <td className="ab-mono">{row.kind}</td>
                  <td className="ab-mono">{row.target}</td>
                  <td>
                    <span className={badgeClass(row.status)}>{row.status}</span>
                  </td>
                  <td>{row.detail}</td>
                  <td className="ab-mono">{row.createdAt}</td>
                </tr>
              ))}
            </tbody>
          </table>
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
