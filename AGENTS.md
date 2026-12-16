# ARES project instructions

- Keep project state and dependency caches inside this workspace.
- Use Python 3.12 and uv. Run Ruff, mypy, and pytest before handoff.
- Develop against fixtures and mocked transports. Never send real test orders.
- Keep LIVE gated. Preserve per-signal ownership and reconcile uncertainty using the original correlation ID.

## Dhan credential boundary

- ARES only consumes the Dhan credential provisioned by the external Dhan Token Manager. The Token Manager is solely responsible for the credential lifecycle.
- Never generate, renew, revoke, replace, or modify Dhan credentials, including in local credential files. Never call a credential renewal endpoint or run a credential-writing onboarding command.
- Never modify or interfere with the external Dhan Token Manager. Keep it and its project outside the scope of ARES work.
- For credential handling, ARES may perform read-only authentication and connectivity checks with the provisioned credential. If authentication fails or the credential will expire before the session, report the failure or expiry and leave credential management to the Token Manager. Keep existing LIVE readiness gates in force.
- This boundary applies to startup, preflight, audits, debugging, and recovery.
