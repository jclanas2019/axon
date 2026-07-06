# Security Policy

## Reporting a vulnerability

Please report security issues privately to security@axon.example rather than via
public issues. We aim to acknowledge within 3 business days.

## Production notes

- Always run behind TLS (`wss://`) and enable authentication (`AXON_AUTH_TOKEN`).
- Connections carry a **principal** (id, tenant, scopes). Fan-out `publish` is
  isolated per tenant, and the `sys.*` control plane requires the `control`
  scope and a same-tenant target (`admin` crosses tenants). Configure principals
  via `AXON_AUTH_TOKENS`. Denied operations return a `sys.denied` event.
