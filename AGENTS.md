# ARES project instructions

- Keep project state and dependency caches inside this workspace.
- Use Python 3.12 and uv. Run Ruff, mypy, and pytest before handoff.
- Develop against fixtures and mocked transports. Never send real test orders.
- Keep LIVE gated. Preserve per-signal ownership and reconcile uncertainty using the original correlation ID.
