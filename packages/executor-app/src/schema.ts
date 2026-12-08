/**
 * Typed Executor App schemas (`apps` runtime validators) shared between server tools and the UI.
 */

import { type JsonObject, type Schema, array, boolean, json, number, object, record, string } from "apps";

export const BusConfigView = object({
  olympusUrl: string(),
  executorMcpUrl: string(),
  webhookUrl: string().optional(),
  allowInsecureHttp: boolean(),
  hasOlympusToken: boolean(),
  hasWebhookSecret: boolean(),
  hasExecutorToken: boolean(),
  updatedAt: string(),
});

export interface EventRoute {
  readonly routeKey: string;
  readonly eventName: string;
  readonly arguments?: JsonObject | undefined;
  readonly subscriptionId: string;
  readonly webhookUrl: string;
  readonly status: string;
  readonly expiresAt: string;
  readonly refreshBefore: string;
  readonly updatedAt: string;
}

export const EventRouteRecord: Schema<EventRoute> = object({
  routeKey: string(),
  eventName: string(),
  arguments: record(json()).optional(),
  subscriptionId: string(),
  webhookUrl: string(),
  status: string(),
  expiresAt: string(),
  refreshBefore: string(),
  updatedAt: string(),
});

export const DeliveryRecord = object({
  id: string(),
  kind: string(),
  target: string(),
  status: string(),
  detail: string(),
  createdAt: string(),
});

export const RenewalSummary = object({
  checked: number(),
  renewed: array(EventRouteRecord),
  failed: array(object({ routeKey: string(), error: string() })),
});

export const WakeDeliveryResult = object({
  deliveryId: string(),
  kind: string(),
  to: string(),
  delivery: string(),
  status: string(),
  httpStatus: number(),
  detail: string(),
});

export const WebhookVerifyResult = object({
  verified: boolean(),
  reason: string().optional(),
  kind: string().optional(),
  challenge: string().optional(),
  app: string().optional(),
  event: string().optional(),
  deliveryId: string().optional(),
  subjects: array(string()).optional(),
});
