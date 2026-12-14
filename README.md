# ARES Trading System

ARES replicates explicit Telegram instructions for single-leg NIFTY CE and PE purchases. It starts in SHADOW and keeps execution mode and filled quantity with each signal. The parser is provisional and is based on the supplied examples.

## Local setup and fixture demo

From the repository root in PowerShell, with uv available:

```powershell
$env:UV_CACHE_DIR = Join-Path $PWD '.uv-cache'
$env:UV_PYTHON_INSTALL_DIR = Join-Path $PWD '.uv-python'
uv python install 3.12 --no-bin --no-registry
uv sync --locked --python 3.12
.\scripts\ares.ps1 demo
```

Run `.\scripts\ares.ps1 demo-dashboard` in a second terminal and open [the local dashboard](http://127.0.0.1:8501). The demo replays a BUY and CLOSED instruction with synthetic top-of-book depth. It stores evidence in `data/demo.sqlite3`. Stop each process with Ctrl+C in its own terminal.

## Connect real data in SHADOW

For the connected ARES deployment, the operator setup window collects Telegram and optional Dhan credentials without echo. Windows restricts the project-local `data/private/` directory to the launching user. The Telegram session and credentials stay there. On first setup, enter the exact provider channel title. Setup verifies the private broadcast channel, saves its identity in `data/channel.json`, and writes its signed ID into local configuration. The collector checks both local values before subscribing.

The connected launcher starts independent collector and loopback dashboard processes, reloads the collector on local credential, channel, config, or master changes, and blocks LIVE in both the dashboard and the execution runtime. Connected SHADOW stays in capture-only until the exact expiry is configured, genuine provider-authorized messages have been validated and marked with `runtime.provider_format_confirmed`, and Dhan credentials are present. The Dhan transport allows the read-only profile and quote endpoints. The probe contract checks access and never supplies an expiry for execution.

The connected dashboard shows available Telegram text within the channel retention window. Content-protected posts are represented by metadata. Telegram deletion events and the retention cleanup redact local content. The Monday startup task refreshes and validates the official master before ensuring the two project processes are running. An interactive Windows session is required for that task.

Independent SHADOW management requires `product = "INTRADAY"`, `independent_exit = true`, and explicit IST entry and square-off times. A fresh Dhan Full WebSocket book triggers a full simulated exit when the best bid reaches option T1 or falls to the active option SL. Executable bid and available depth determine the simulated fill. Explicit option-premium stops only tighten. T2, ATR calculations, and model bookings do not place orders. The configured 15:00 IST entry cutoff and 15:10 IST square-off precede Dhan's published derivatives intraday times. An unavailable book can leave an exit pending. The ledger blocks new entries on later days until older managed exposure is resolved.

The project-only Windows recovery task (`scripts/connected.ps1 -Action schedule-recovery`) checks both components every minute after sign-in. It reuses the launcher lock and process identity records. The collector restores the SHADOW ledger and subscriptions before it can fill a new order. An interrupted simulated exit resumes under its original correlation ID. Simulated protection depends on the running collector and fresh data. Dhan's [Super Order terms](https://dhan.co/regulatory-and-other-information-pdf/Dhan_Super_Order_TC.pdf#page=2) allow linked legs to remain active after a manual exit. Shared-account netting leaves their ARES ownership unverified, so this mode disables LIVE and makes no broker order calls.

`scripts/connected.ps1 -Action schedule-market` registers the ARES-only weekday 08:30 IST master refresh and SHADOW startup beginning the next weekday. The existing minute recovery task still requires an interactive Windows session. Use a fresh Dhan token and an explicit current expiry for each session.

The scheduled `connected-shadow` runtime stays read-only. The separate `connected-native` entry point uses an approved Dhan account and a separate account-bound ARES ledger. It refuses promotion of the recorded SHADOW account. It starts in SHADOW and requires the protected dashboard command for new LIVE entries. The native dashboard view reads only that account-bound ledger. Dhan verification, matched exposure and orders, current contracts and quotes, and a dated managed LIVE policy gate admission. The local defaults leave the native path disabled.

Set the native `[live]` and `[runtime]` overrides in `data/private/native.toml`. Select `dedicated_account = true` for an exclusive account or `exclusive_intraday = true` when the account holder reserves NSE F&O INTRADAY for ARES. The INTRADAY scope checks positions, regular orders and parked Super Order legs. External MARGIN activity stays outside ARES ownership. Shared account funds and product conversions remain account-level risks.

Use `python -m ares.onboard --native-dhan` from the project environment to enter the token with hidden input. The native launcher reads the dedicated credentials from `data/private/.env.native`. The ARES launcher supports explicit native collector, dashboard, startup and recovery profiles. Existing registrations remain SHADOW unless explicitly changed. The native profile uses instrument-master lots and accepts a separately configured provider-age limit of up to 180 seconds. Telegram publication freshness and the intraday entry cutoff apply. The local SHADOW dashboard exposes authenticated pause, resume, and owned-trade emergency controls, with LIVE activation locked.

Native recovery uses the original correlation ID and reconciles fills against Dhan's trade book even when new entries switch to SHADOW. Dhan describes OCO cancellation when a linked target or stop executes. Its public API documents per-leg modification and cancellation. ARES leaves working protection intact when provider closure, emergency exit or square-off requests an early exit, and displays the unresolved exit. A standalone ARES sell requires confirmed terminal linked legs and reconciled residual ownership. Keep native LIVE gated until account order permissions, IP compatibility and a protected broker-supported early exit are verified.

Collector startup and recovery use the weekday 08:30–15:35 IST window. The recovery task checks exposure at 15:30 and checks again before stopping the collector at or after 15:35. ARES checks ledger ownership, pending intents and linked legs. A deployed native account also requires a read-only broker flatness check. Uncertain results keep the collector available for reconciliation. The manual stop marker prevents automatic collector recovery until an explicit start.

The loopback dashboard has its own lifecycle on port 18741. The `dashboard-start` action starts only Streamlit, and `schedule-dashboard` installs a task that starts it at Windows sign-in and checks it every minute. A collector shutdown leaves the dashboard available for reporting and settings.

An explicit `native_startup_live` request makes the native collector wait for LIVE eligibility without admitting SHADOW entries. Initial deployment runs `python -m ares.native_preflight` for the protected account and source IP. An unsuccessful preflight leaves the native collector stopped. After startup, ARES also checks the dated session, Telegram, current quotes and broker reconciliation before admitting LIVE entries. An authenticated switch to SHADOW overrides the startup request for that session, including across recovery.

### Standalone configuration

1. Copy `.env.example` to `.env` and `config/example.toml` to `config/local.toml`. Enter Telegram API ID and hash, Dhan client ID and token with Data API access, and a strong random dashboard control secret locally.
2. Run `.\scripts\ares.ps1 telegram-login` to create an ARES-only session and find the signed Telegram chat IDs. Add each source and parser to local TOML. Configure the signed provider sender IDs in `trusted_senders` for any source that will be used in LIVE.
3. Save the current Dhan detailed scrip master as `data/instruments.csv` while the engine is stopped. Refresh it before the trading session. The engine indexes the file at startup. [Dhan detailed instrument master](https://images.dhan.co/api-data/api-scrip-master-detailed.csv)
4. Set the exact SHADOW expiry for signals with no explicit expiry and review the simulation lot count, limit buffer, and estimated INR fee. Use `warm_strikes` to cache both option sides for configured expiries. Set REST limits and freshness thresholds for the account and entitlement. [Dhan API limits](https://dhan.co/support/platforms/dhanhq-api/what-are-the-api-rate-limits-for-dhan/)
5. Run `.\scripts\ares.ps1 run` and then `.\scripts\ares.ps1 dashboard` in separate terminals. Review the message audit, observed depth, and reconciliation before interpreting results.

## LIVE prerequisites

Validate genuine source messages in SHADOW. Confirm exact expiry handling, lot count, the immediate entry rule, marketable limit pricing and its tick buffer, Dhan product, a dated IST session, provider-only end-of-day handling, and any partial exit syntax. The currently supported policies are in `config/example.toml`. Provide a dedicated Dhan account with F&O and market data access, the required static IP registration, and verified provider sender IDs for the configured chats. LIVE must be activated from the dashboard with the local secret and confirmation. The application checks the configured session, Telegram sources, observed market data and broker reconciliation, then rechecks readiness and contract depth at dispatch. [Dhan API documentation](https://docs.dhanhq.co/api/v2/), [Dhan order integration reference](https://github.com/dhan-oss/dhanhq-skills/blob/main/skills/dhanhq/references/orders.md)

The dashboard binds to loopback. Pause applies to new entries. Emergency exit pauses entries, requests closure of tracked positions, and waits for verified ownership, eligible quotes and an authorized order window. Closing a signal with a pending entry cancels the verified remainder and waits for the terminal entry report before selling confirmed fills. Review any outstanding or uncertain LIVE order in Dhan before shutting down the engine.

## Verification

```powershell
.\.venv\Scripts\ruff.exe format --check src tests
.\.venv\Scripts\ruff.exe check src tests
.\.venv\Scripts\mypy.exe src tests
.\.venv\Scripts\python.exe -m pytest --basetemp data/pytest
.\scripts\ares.ps1 benchmark -Samples 500
```

The benchmark uses a temporary SQLite WAL ledger and fixture depth. It includes durable writes and reports nearest-rank percentiles in milliseconds. See [architecture and operating behavior](docs/architecture.md) for the scope of the measurements and the recovery rules.
