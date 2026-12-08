# Security Policy

## Reporting a Vulnerability

Please report security vulnerabilities privately to **security@sibylline.group** rather than opening a public issue.

## Security Guarantees

- **Constant-time verification:** Standard Webhooks signatures (`v1,<base64 HMAC-SHA256>`) are verified over raw request bytes using `crypto.subtle.verify` with a bounded timestamp tolerance (±300 seconds) and bounded signature count (max 8).
- **Content-free envelopes:** `parseExecutorWebhookDelivery` strips app payload prose and emits only bounded routing pointers (`app`, `event`, `event_id`, `subscription_id`).
- **Secret redaction:** `refuseSecretPrefixes` refuses outbound channel bodies carrying credential prefixes (`sib_`, `obl_`, `ghp_`, `lin_api_`, `sk_`, etc.).
- **Supply-chain hardening:** `.npmrc` pins `ignore-scripts=true`, `minimum-release-age=10080`, and `audit-level=moderate`; npm releases authenticate via GitHub OIDC trusted publishing with zero long-lived registry tokens.
