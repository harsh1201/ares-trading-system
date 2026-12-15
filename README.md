# ARES Trading System

ARES processes Telegram signals for single-leg NIFTY CE and PE purchases. The read-only connected SHADOW profile and gated native Dhan normal-order profile use separate account-bound ledgers. Each trade retains its execution mode and filled quantity.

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

The connected SHADOW collector uses a read-only broker and runs independently of the loopback dashboard. Connected SHADOW stays in capture-only until the exact expiry is configured, genuine provider-authorized messages have been validated and marked with `runtime.provider_format_confirmed`, and Dhan credentials are present. The Dhan transport allows the read-only profile and quote endpoints. The probe contract checks access and never supplies an expiry for execution.

The connected dashboard shows available Telegram text within the channel retention window. Content-protected posts are represented by metadata. Telegram deletion events and the retention cleanup redact local content. The market startup task refreshes the instrument master before starting the collector. Scheduled startup and recovery require Windows sign-in.

Independent SHADOW management requires `product = "INTRADAY"`, `independent_exit = true`, and explicit IST entry and square-off times. A fresh Dhan Full WebSocket book triggers a full simulated exit when the best bid reaches option T1 or falls to the active option SL. Executable bid and available depth determine the simulated fill. Explicit option-premium stops only tighten. T2, ATR calculations, and model bookings do not place orders. The configured 15:00 IST entry cutoff and 15:10 IST square-off precede Dhan's published derivatives intraday times. An unavailable book can leave an exit pending. The ledger blocks new entries on later days until older managed exposure is resolved.

The ARES collector recovery task checks the configured profile every minute after sign-in. It reuses the launcher lock and process identity records. The collector restores the SHADOW ledger and subscriptions before it can fill a new order. An interrupted simulated exit resumes under its original correlation ID. Simulated protection depends on the running collector and fresh data. Dhan's [Super Order terms](https://dhan.co/regulatory-and-other-information-pdf/Dhan_Super_Order_TC.pdf#page=2) allow linked legs to remain active after a manual exit. Shared-account netting leaves their ARES ownership unverified, so this mode disables LIVE and makes no broker order calls.

`scripts/connected.ps1 -Action schedule-market` registers the ARES-only weekday 08:30 IST master refresh and collector startup. The corresponding `schedule-recovery` action registers one-minute collector recovery. Register both with `-Native` for the native profile. Existing Windows task names include `Connected SHADOW` for both profiles. Verify the registered action arguments to identify the profile.

The scheduled `connected-shadow` runtime stays read-only. The separate `connected-native` entry point uses an approved Dhan account and a separate account-bound ARES ledger. It refuses promotion of the recorded SHADOW account. The native dashboard defaults to the MOM LIVE performance records. The original SHADOW ledger remains available through explicit account selection. The dashboard displays the configured startup request separately from the collector's confirmed runtime mode. Dhan verification, matched exposure and orders, current contracts and quotes, and a dated managed LIVE policy gate admission. The local defaults leave the native path disabled.

Set the native `[live]` and `[runtime]` overrides in `data/private/native.toml`. Select `dedicated_account = true` for an exclusive account or `exclusive_intraday = true` when the account holder reserves NSE F&O INTRADAY for ARES. The INTRADAY scope checks positions, regular orders and parked Super Order legs. External MARGIN activity stays outside ARES ownership. Shared account funds and product conversions remain account-level risks.

Use `python -m ares.onboard --native-dhan` from the project environment to enter the token with hidden input. The native launcher reads the dedicated credentials from `data/private/.env.native`. The ARES launcher supports explicit native collector, dashboard, startup and recovery profiles. Existing registrations remain SHADOW unless explicitly changed. The native profile uses instrument-master lots and keeps the Telegram publication, provider-age, and intraday entry limits. The authenticated lot control applies positive whole-lot changes to new trades. New native entries use a normal INTRADAY BUY LIMIT at the configured marketable limit. Admission requires a fresh executable bid and ask. Orders can fill partially across eligible prices within the limit. Historical Super Orders still reconcile using their existing journal and original correlation IDs.

Native protection uses a separate DAY SELL SL-LIMIT at the original option SL, with the sell limit one contract tick below the trigger. On detecting a partial entry, ARES cancels the owned entry remainder and verifies its terminal status and final fills before sizing the stop. This leaves interim exposure between the first fill and confirmed protection. A rejected protective stop or a price that has already breached an unsent stop requests an exit and blocks fresh entries while exposure is unresolved. Later provider stop updates are informational for native LIVE.

New LIVE trades require tick-aligned option-premium SL, T1 and T2 levels. One filled lot exits entirely at T1. For two or more whole filled lots, T1 books half the confirmed lots rounded down. T2 receives the remaining confirmed quantity. The engine freezes the allocation when the entry reaches a terminal broker state. A filled quantity below two whole lots exits entirely at T1. Lot changes apply to new admissions.

ARES reconciles the scoped account and waits for broker confirmation that the existing stop is terminal before sending a T1 sell. The T1 and T2 limits use IOC and preserve their respective target prices. A partial fill, zero fill, or loss of the executable T1 book restores the original stop on the residual. ARES allows at most three consecutive T1 attempts without confirmed fill progress. The count survives restart and resets after a confirmed T1 fill. Once the full T1 tranche is confirmed, ARES puts a replacement stop on the residual at the weighted actual entry price, rounded up to a valid tick, and arms T2 after the broker confirms the stop. If the stop fills during cancellation, confirmed stop fills take precedence. Telegram closure, emergency exit, and 15:10 IST square-off still close the confirmed residual. An uncertain submit is reconciled under its original correlation ID. A timed-out cancellation can be attempted again only for the same owned order ID after REST and the scoped account confirm it is still working. There are at most three cancellation attempts, spaced at least ten seconds apart. Urgent native closes use one DAY limit at a time. The first limit is one tick through the fresh bid, with a durable floor at most four ticks below that initial bid. If the order still works after three seconds, ARES requests cancellation after scoped reconciliation. Three seconds is a cancellation eligibility threshold. Broker response, cancel confirmation and the reconciliation cadence determine the actual interval. ARES confirms the terminal order state and residual fills, restores the broker-side stop, and waits for matching PENDING protection before either of two bounded retries. A price below the floor, unavailable executable data or exhausted retries retains the exit obligation for review. Protective stops and exits cannot work simultaneously for the same trade.

The position can be unprotected between confirmed stop cancellation and the residual exit fill or replacement stop. SL-LIMIT can remain unfilled after a price gap. A pending DAY exit offers time to match and leaves downside exposure while it works. A lost response, stale quote, or rejected replacement can leave exposure requiring operator review. An explicit `normal_live_validation_day` authorizes the initial normal-order LIVE session only when it matches the configured IST session date. Keep `normal_live_verified` false until the broker lifecycle has been verified. Prior Super Order verification does not unlock the normal-order profile. Each entry still requires a fresh book for its own contract and reconciled broker exposure. Dhan enforces available funds and exchange limits. ARES records confirmed broker rejection details and reconciles uncertain submissions by their original correlation IDs. [Dhan SL-LIMIT behavior](https://dhan.co/support/orders-and-positions/order-placement-and-modifications/how-does-the-stop-loss-limit-order-works/)

Collector startup and recovery use the weekday 08:30–15:35 IST window. The recovery task checks exposure at 15:30 and checks again before stopping the collector at or after 15:35. ARES checks ledger ownership, pending intents and linked legs. A deployed native account also requires a read-only broker flatness check. Uncertain results keep the collector available for reconciliation. The manual stop marker prevents automatic collector recovery until an explicit start.

The loopback dashboard has its own lifecycle on port 18741. The `dashboard-start` action starts only Streamlit, and `schedule-dashboard` installs a task that starts it at Windows sign-in and checks it every minute. A collector shutdown leaves the dashboard available for reporting and settings.

An explicit `native_startup_live` request makes the native collector wait for LIVE eligibility without admitting SHADOW entries. Initial deployment runs `python -m ares.native_preflight` for the protected account and source IP. An unsuccessful preflight leaves the native collector stopped. After startup, ARES also checks the dated session, Telegram, current quotes and broker reconciliation before admitting LIVE entries. An authenticated switch to SHADOW overrides the startup request for that session, including across recovery.

### Standalone configuration

1. Copy `.env.example` to `.env` and `config/example.toml` to `config/local.toml`. Enter Telegram API ID and hash, Dhan client ID and token with Data API access, and a strong random dashboard control secret locally. The loopback dashboard uses this secret for mode changes and emergency exit. Lot sizing and entry pause or resume use the local dashboard without unlocking those controls.
2. Run `.\scripts\ares.ps1 telegram-login` to create an ARES-only session and find the signed Telegram chat IDs. Add each source and parser to local TOML. Configure the signed provider sender IDs in `trusted_senders` for any source that will be used in LIVE.
3. Save the current Dhan detailed scrip master as `data/instruments.csv` while the engine is stopped. Refresh it before the trading session. The engine indexes the file at startup. [Dhan detailed instrument master](https://images.dhan.co/api-data/api-scrip-master-detailed.csv)
4. Set the exact SHADOW expiry for signals with no explicit expiry and review the simulation lot count, limit buffer, and estimated INR fee. Use `warm_strikes` to cache both option sides for configured expiries. Set REST limits and freshness thresholds for the account and entitlement. [Dhan API limits](https://dhan.co/support/platforms/dhanhq-api/what-are-the-api-rate-limits-for-dhan/)
5. Run `.\scripts\ares.ps1 run` and then `.\scripts\ares.ps1 dashboard` in separate terminals. Review the message audit, observed depth, and reconciliation before interpreting results.

## Runtime evidence

The connected collector writes sanitized, rotating JSON lines to `logs/execution.jsonl`. The dashboard diagnostics show the process revision and session, independent Telegram push and history evidence, the order-update stream, last broker reconciliation and dispatcher progress, and unresolved exits. Protection-gap duration is measured from observed broker evidence and cannot establish the exact exchange-side gap.

Native `reconciliation_cycle` records the UTC start and elapsed time of each cycle, including incomplete cycles. `live_readiness_transition` records the exact gate reason and the previous sampled state's duration at the configured control interval. Correlate `entry_dispatch_wait` and `order_dispatch` by order correlation to see blocker changes and time since durable admission. A retired entry records its final cause.

For a new WebSocket subscription, `market_first_executable_quote` measures from the start of the send for that contract to the first valid book accepted by the quote cache. A cached book from an existing subscription has no new subscription sample. Match `broker_snapshot` events by trade and process lifetime. Subtract the monotonic timestamp of a BUY fill observation from the first working SL snapshot covering the residual to measure entry-to-protection. Subtract a zero-fill terminal stop cancellation observation from a later confirmed exit fill observation for the same trade to measure cancellation-to-exit. Use the fill-to-flat observation for a full exit. Missing events and observations across a restart cannot supply a duration.

A bounded Telegram history poll accounts for retained messages missing from push delivery. A recovered entry must meet the same freshness and admission rules as a push entry. A recovered closure may arrive after the freshness window. It requires a verified sender, an explicit signal ID and a matching active lifecycle with a closure published after entry. The history cursor scans newer message IDs. If push delivery misses an edit to a message at or below the cursor, the history poll can miss it too. Posts deleted before either delivery path saw them cannot be recovered. Channel inactivity alone is not evidence of a delivery failure.

## Native session rollover and exposure recovery

For an unresolved normal-order BUY fully offset by a separately identified manual MARKET SELL, keep entries paused and use `python -m ares.manual_exit ORIGINAL_CORRELATION BUY_ORDER_ID MANUAL_SELL_ORDER_ID` for a read-only dry run. The command requires the bound exclusive INTRADAY account, a pending close for the original trade, exact matching fills and confirmed broker flatness. While the collector is stopped, append `--apply` to record the broker fills and manual attribution in one ledger transaction. The engine lock prevents concurrent collection during the write. Confirm ledger and broker flatness before restarting and resuming.

Before a new LIVE session, confirm the intended IST trading date and exact option expiry in the native policy. Refresh the instrument master and verify it contains the selected contract expiry. The dated session policy prevents entries after its configured day, and expired instruments are ineligible. Session and expiry selection are explicit operator configuration.

Initial native deployment runs preflight and requires both ledgers flat. Recovery of an already deployed native profile reconciles the bound account and original correlation IDs, including when the entry mode is SHADOW. An unresolved prior-session LIVE trade blocks new LIVE admission and requires broker ownership review. ARES cannot automatically sell a previous-session trade or an expired contract.

If a position or order survives square-off, keep ARES paused and available for reconciliation. In Dhan, verify the owned order IDs, BUY and SELL fills, net NSE F&O INTRADAY quantity, and protective-order statuses against the ARES ledger. Coordinate any residual close or cancellation with Dhan support, especially when a leg is working, a fill is uncertain, or the contract has expired. Confirm the protective order is terminal before treating an exit as complete. An old Super Order also requires checking its linked legs. Leave external orders and MARGIN positions outside this procedure. Resume only when broker and ledger evidence agree and the owned quantity and pending legs are resolved. Preserve the ledger and correlation IDs. [Dhan manual exit and linked legs](https://dhan.co/support/orders-and-positions/super-orders-on-dhan/can-i-manually-exit-the-position-created-by-a-super-order/)

## Verification

```powershell
.\.venv\Scripts\ruff.exe format --check src tests
.\.venv\Scripts\ruff.exe check src tests
.\.venv\Scripts\mypy.exe src tests
.\.venv\Scripts\python.exe -m pytest --basetemp data/pytest
.\scripts\ares.ps1 benchmark -Samples 500
```

The benchmark uses a temporary SQLite WAL ledger and fixture depth. It includes durable writes and reports nearest-rank percentiles in milliseconds. See [architecture and operating behavior](docs/architecture.md) for the scope of the measurements and the recovery rules.


## Release-candidate verification

`python scripts/benchmark-reconciliation.py` runs three identical mocked cycles per pacing policy. It holds broker RTT constant and measures the scoped read cycle and the next protective acknowledgement. These timings exclude exchange execution, quote delivery and position-protection confirmation.

`python scripts/replay-live-session.py ORIGINAL_ARES_ROOT NEW_REPLAY_DIRECTORY` reads the 15 December capture and creates disposable SQLite ledgers with simulated transport. Historical BUY and SELL evidence comes from confirmed records. The corrected replay consumes observed BUY response shapes at the accepted-order boundary. The uninterrupted replay runs the actual eight Telegram signals without the operator pause. Unavailable bid and depth are recorded as unavailable. Neither replay assigns a counterfactual execution P&L.

The native scoped account reads have their own four-request-per-second pacing lane. Order mutations and order-specific reconciliation keep their configured lane. Account ownership, order ID tracking and the entry freshness window remain in force. Broker or exchange compatibility beyond observed evidence must be verified before releasing the candidate. [Dhan API rate limits](https://dhan.co/support/platforms/dhanhq-api/what-are-the-api-rate-limits-for-dhan/)
