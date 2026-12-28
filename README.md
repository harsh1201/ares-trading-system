# ARES Trading System

ARES processes Telegram signals for single-leg intraday option purchases. Spanquant uses the gated native Dhan TALOS path for NIFTY CE and PE. Trade With Jitu supports NIFTY and SENSEX in a separate SHADOW-only simulation path. The original connected SHADOW profile and the native profile use separate account-bound ledgers; Jitu simulations live in the native ledger but never enter its broker order queue. Each trade retains its execution mode and filled quantity.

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

For the connected ARES deployment, use an authorized Telegram session and the verified private-channel identity in `data/channel.json` and local configuration. Windows restricts the project-local `data/private/` directory to the launching user. The collector checks the signed channel ID, title and identity before subscribing. Dhan credentials are provisioned by the external Token Manager; do not run credential-writing onboarding or change the provisioned credential.

The connected SHADOW collector uses a read-only broker and runs independently of the loopback dashboard. Connected SHADOW stays in capture-only until the exact expiry is configured, genuine provider-authorized messages have been validated and marked with `runtime.provider_format_confirmed`, and Dhan credentials are present. The Dhan transport allows the read-only profile and quote endpoints. The probe contract checks access and never supplies an expiry for execution.

The native ledger keeps permitted Telegram revisions received within the retention window, including edits. Deletion creates an audit event without closing a trade. SHADOW redacts deleted and expired content. Protected posts and already expired history are metadata only.

Independent SHADOW management requires `product = "INTRADAY"`, `independent_exit = true`, and explicit IST entry and square-off times. A fresh Dhan Full WebSocket book triggers a full simulated exit when the best bid reaches option T1 or falls to the active option SL. Executable bid and available depth determine the simulated fill. Explicit option-premium stops only tighten. T2, ATR calculations, and model bookings do not place orders. The configured 15:00 IST entry cutoff and 15:10 IST square-off precede Dhan's published derivatives intraday times. An unavailable book can leave an exit pending. The ledger blocks new entries on later days until older managed exposure is resolved.

The ARES collector recovery task checks the configured profile every minute. It reuses the launcher lock and process identity records. The collector restores the ledger and subscriptions before admitting a new order. Interrupted exits reconcile under their original correlation IDs.

`scripts/connected.ps1 -Action schedule-market -Native` registers the 08:30 IST startup check. ARES uses the NSE F&O calendar to identify trading sessions. The corresponding `schedule-recovery -Native` action registers one-minute recovery. Both accept `-SchedulerShell` with the path to a durable PowerShell 7 installation and `-SchedulerLogon`. Use a noninteractive registration only after confirming that its Windows identity can access the project and reach Dhan. Interactive registrations require Windows sign-in. Existing task names include `Connected SHADOW` for both profiles. Verify the native action arguments and logon mode in Task Scheduler.

The scheduled `connected-shadow` runtime stays read-only. The separate `connected-native` entry point uses an approved Dhan account and a separate account-bound ARES ledger. It refuses promotion of the recorded SHADOW account. The native dashboard defaults to the MOM LIVE performance records. The original SHADOW ledger remains available through account selection. The dashboard shows the collector's confirmed runtime mode and admission gate. The local defaults leave the native path disabled.

Set the native `[live]` and `[runtime]` overrides in `data/private/native.toml`. Select `dedicated_account = true` for an exclusive account or `exclusive_intraday = true` when the account holder reserves NSE F&O INTRADAY for ARES. The INTRADAY scope checks positions, regular orders and parked Super Order legs. External MARGIN activity stays outside ARES ownership. Shared account funds and product conversions remain account-level risks.

The native launcher reads the credential provisioned by the external Dhan Token Manager from `data/private/.env.native`. The collector reloads the provisioned file when it changes. LIVE requires the persistent account approval, TALOS regular-stop payload approval, broker authentication and order access, verified ownership, Telegram readiness and an executable option book. The TALOS path uses exclusive INTRADAY scope and the existing account binding.

Native execution uses regular DAY LIMIT orders. It reads available capital before sending the first BUY and sizes fixed lots or 4% risk at the maximum chase price. It cancels and verifies a working order before another BUY attempt. The first confirmed exposure receives a DAY SELL SL-LIMIT with a ₹2 trigger-to-limit gap. One verified failure can be retried. Two failed placements initiate a bounded emergency DAY LIMIT exit.

T1 can arrive through a fresh option bid or an authenticated Telegram update. A multi-lot trade reduces the existing stop in place before sending the T1 tranche. Partial and zero fills reconcile before protection is resized. Once the tranche is fully confirmed, the runner locks half the distance from weighted entry to option T1, rounded to the contract tick. An already crossed floor uses the owned full-exit path. T2 promotes protection to the T1 floor or a higher eligible option ATR. A one-lot trade closes at T1 by default.

Full exits reconcile the owned position and confirm the conflicting stop is terminal before sending a DAY LIMIT. A three-second watchdog makes the order eligible for cancellation. Up to two retries recheck scoped positions and step the limit down ₹1.50. Unconfirmed cancellation fences replacement orders and conflicting protection. TALOS records each cancellation attempt before dispatch. If the original broker order is still confirmed working, ARES may retry cancellation after at least ten seconds, up to three attempts in total per order including the first. Failed status checks never authorize another cancellation or a replacement. After the limit, reconciliation continues and an unresolved order requires operator review. A later authenticated CLOSED can rearm an exhausted exit. A triggered SL-LIMIT or a working DAY LIMIT may remain unfilled. See [TALOS execution and acceptance](docs/talos-parity.md) for release gates, evidence and rollback.

Native collector startup and recovery use the 08:30–15:35 IST window on verified sessions. Master refresh blocks new LIVE admissions during download and replacement. The last verified master stays available for position management until the candidate passes expiry validation and the broker and ledgers reconcile flat. Existing or uncertain exposure defers replacement. The collector keeps entries blocked until it has loaded the replacement. Scheduled admissions also require the current session’s master proof. The recovery task checks exposure at 15:30 and again before stopping at or after 15:35. Native shutdown requires verified broker flatness, resolved owned intents and linked legs. Simulation-only SHADOW exposure does not keep the native collector running. The manual stop marker prevents automatic collector recovery until an explicit start.

The loopback dashboard has its own lifecycle on port 18741. The `dashboard-start` action starts only Streamlit, and `schedule-dashboard` installs a task that starts it at Windows sign-in and checks it every minute. A collector shutdown leaves the dashboard available for reporting and settings.

An explicit `native_startup_live` request holds entry admission until LIVE is eligible. Unattended mode runs the account-specific read-only preflight before new admissions in each collector session. Recovery still manages existing owned positions before the flat-session preflight can pass. An authenticated switch to SHADOW persists across restarts and subsequent sessions until an authenticated LIVE request passes readiness checks. An explicit pause or emergency hold survives subsequent sessions and requires an operator resume.

### Standalone configuration

1. Copy `.env.example` to `.env` and `config/example.toml` to `config/local.toml`. Enter Telegram API ID and hash, Dhan client ID and token with Data API access, and a strong random dashboard control secret locally. Open the dashboard directly on its loopback address. Its server signs privileged commands with the configured secret, and the collector verifies those signatures. LIVE activation and emergency exit require confirmation. Serve the dashboard on loopback without a reverse proxy or tunnel.
2. Run `.\scripts\ares.ps1 telegram-login` to create an ARES-only session and find the signed Telegram chat IDs. Add each source and parser to local TOML. Configure the signed provider sender IDs in `trusted_senders` for any source that will be used in LIVE.
3. Save the current Dhan detailed scrip master as `data/instruments.csv` while the engine is stopped. Refresh it before the trading session. The engine indexes the file at startup. [Dhan detailed instrument master](https://images.dhan.co/api-data/api-scrip-master-detailed.csv)
4. Set the exact SHADOW expiry for signals with no explicit expiry and review the simulation lot count, limit buffer, and estimated INR fee. Use `warm_strikes` to cache both option sides for configured expiries. Set REST limits and freshness thresholds for the account and entitlement. [Dhan API limits](https://dhan.co/support/platforms/dhanhq-api/what-are-the-api-rate-limits-for-dhan/)
5. Run `.\scripts\ares.ps1 run` and then `.\scripts\ares.ps1 dashboard` in separate terminals. Review the message audit, observed depth, and reconciliation before interpreting results.

## Runtime evidence

The connected collector writes sanitized, rotating JSON lines to `logs/execution.jsonl`. The dashboard diagnostics show the process revision and session, independent Telegram push and history evidence, the order-update stream, last broker reconciliation and dispatcher progress, and unresolved exits. Protection-gap duration is measured from observed broker evidence and cannot establish the exact exchange-side gap.

The native collector records usable Full-feed books for owned LIVE intents and positions and the NIFTY ticks it already receives. Capture files are append-only JSONL under `data/private/market-capture/YYYY-MM-DD` using the IST session date. Each row carries UTC and monotonic receipt time and a run ID. Option book rows link to native ledger trade IDs and give the top bid and ask, their available sizes and LTP. An exit at the best bid is only supported to the displayed quantity. Feed gaps, stale or unusable books, sequence drops and unclean restarts are recorded. A missing-quote interval is closed by the next usable observation or scope change. A process killed while recording can lose the last queued observations and leave a torn final line.

The collector appends to an 8,192-record in-memory queue. A daemon writer handles all storage, rolls 8 MiB segments and prunes recorder files to 30 calendar days and 512 MiB. A full queue or a failed disk write drops capture records. The writer retries storage without holding up the collector. No extra broker subscription or request is needed. Monitor research coverage using the recorded gaps and drops.

For offline analysis, run `python -m ares.market_research YYYY-MM-DD` from the project environment. It emits the capture stream plus read-only ledger links for signal, trade, order and fill IDs. Use the fill timestamps to align actual exposure with the books. The joined trade facts include subsequent fills, so use observed timestamps when evaluating a decision that would have been made in real time.

Native `reconciliation_cycle` records the UTC start and elapsed time of each cycle, including incomplete cycles. `live_readiness_transition` records the exact gate reason and the previous sampled state's duration at the configured control interval. Correlate `entry_dispatch_wait` and `order_dispatch` by order correlation to see blocker changes and time since durable admission. A retired entry records its final cause.

For a new WebSocket subscription, `market_first_executable_quote` measures from the start of the send for that contract to the first valid book accepted by the quote cache. A cached book from an existing subscription has no new subscription sample. Match `broker_snapshot` events by trade and process lifetime. Subtract the monotonic timestamp of a BUY fill observation from the first working SL snapshot covering the residual to measure entry-to-protection. Subtract a zero-fill terminal stop cancellation observation from a later confirmed exit fill observation for the same trade to measure cancellation-to-exit. Use the fill-to-flat observation for a full exit. Missing events and observations across a restart cannot supply a duration.

A bounded Telegram history poll accounts for retained messages missing from push delivery. A recovered entry must meet the same freshness and admission rules as a push entry. A recovered closure may arrive after the freshness window. It requires a verified sender, an explicit signal ID and a matching active lifecycle with a closure published after entry. The history cursor scans newer message IDs. If push delivery misses an edit to a message at or below the cursor, the history poll can miss it too. Posts deleted before either delivery path saw them cannot be recovered. Channel inactivity alone is not evidence of a delivery failure.

## Native session rollover and exposure recovery

For an unresolved normal-order BUY fully offset by a separately identified manual MARKET SELL, keep entries paused and use `python -m ares.manual_exit ORIGINAL_CORRELATION BUY_ORDER_ID MANUAL_SELL_ORDER_ID` for a read-only dry run. The command requires the bound exclusive INTRADAY account, a pending close for the original trade, exact matching fills and confirmed broker flatness. While the collector is stopped, append `--apply` to record the broker fills and manual attribution in one ledger transaction. The engine lock prevents concurrent collection during the write. Confirm ledger and broker flatness before restarting and resuming.

For standing native authorization, set `normal_live_verified = true`, `native_startup_live = true` and `native_unattended = true` in the native runtime policy. Remove the three rollout dates and the pinned LIVE expiry. ARES selects the nearest eligible NIFTY expiry from the verified master, including expiry-day contracts. Existing trades keep their original instrument IDs. On regular trading days, LIVE can activate at 09:15 IST once the preflight and readiness gates pass. A bounded set of strikes near the fresh NIFTY index tick supplies the initial option books. The persisted LIVE lot override determines both required startup depth and subsequent entry sizing.

ARES revalidates the NSE F&O calendar hourly during the scheduled session window and retries failures every five minutes. Temporary fetch failures retain the last verified calendar for up to 24 hours. New LIVE entries are blocked once that evidence expires. The bundled 2026 calendar includes the published November 8 special opening. Special sessions require confirmed hours. [NSE/FAOP/71777](https://nsearchives.nseindia.com/content/circulars/FAOP71777.pdf) · [NSE/FAOP/76940](https://archives.nseindia.com/content/circulars/FAOP76940.pdf)

Initial native deployment runs preflight and requires both ledgers flat. Recovery of an already deployed native profile reconciles the bound account and original correlation IDs, including when the entry mode is SHADOW. At 15:30 IST the automatic order window closes. Read-only reconciliation continues for unresolved same-day and earlier positions, and the dashboard surfaces the operator-recovery alert. Restart preserves the ownership and outstanding mutation evidence. Follow the original correlation IDs and verify broker orders, fills and positions before attributing any broker-side square-off or manual close. A zero position snapshot alone cannot attribute the fill. Prior-session exposure blocks new LIVE admission.

If a position or order survives square-off, keep ARES paused and available for reconciliation. In Dhan, verify the owned order IDs, BUY and SELL fills, net NSE F&O INTRADAY quantity, and protective-order statuses against the ARES ledger. Coordinate any residual close or cancellation with Dhan support, especially when a leg is working, a fill is uncertain, or the contract has expired. Confirm the protective order is terminal before treating an exit as complete. An old Super Order also requires checking its linked legs. Leave external orders and MARGIN positions outside this procedure. Resume only when broker and ledger evidence agree and the owned quantity and pending legs are resolved. Preserve the ledger and correlation IDs. [Dhan manual exit and linked legs](https://dhan.co/support/orders-and-positions/super-orders-on-dhan/can-i-manually-exit-the-position-created-by-a-super-order/)

## Dhan credential ownership

The external Dhan Token Manager is solely responsible for generating, renewing, revoking, replacing, and modifying the credential. For credential handling, ARES may consume the provisioned credential and perform read-only authentication and connectivity checks. Never call credential renewal endpoints, run the legacy credential-writing onboarding command, write to the credential file, or modify or interfere with the Token Manager.

During startup, preflight, audits, debugging, and recovery, report authentication failures or upcoming expiry to the operator and leave credential management to the Token Manager. Keep the existing readiness gates in force. After the Token Manager restores access, verify it with the existing read-only preflight.

## Verification

```powershell
.\.venv\Scripts\ruff.exe format --check src tests
.\.venv\Scripts\ruff.exe check src tests
.\.venv\Scripts\mypy.exe src
.\.venv\Scripts\python.exe -m pytest --basetemp data/pytest
.\scripts\ares.ps1 benchmark -Samples 500
```

Run mypy against production source; test typing can be checked separately with `mypy src tests`. The benchmark uses a temporary SQLite WAL ledger and fixture depth, includes durable writes and reports nearest-rank percentiles in milliseconds. See [architecture and operating behavior](docs/architecture.md) for the scope of the measurements and the recovery rules.


## Release-candidate verification

`python scripts/benchmark-reconciliation.py` runs three identical mocked cycles per pacing policy. It holds broker RTT constant and measures the scoped read cycle and the next protective acknowledgement. These timings exclude exchange execution, quote delivery and position-protection confirmation.

`python scripts/replay-live-session.py ORIGINAL_ARES_ROOT NEW_REPLAY_DIRECTORY` reads the 15 December capture and creates disposable SQLite ledgers with simulated transport. Historical BUY and SELL evidence comes from confirmed records. A reproduces recorded boundaries, B runs the previous remediation, and C evaluates parity at the same boundaries with and without the historical pauses. D uses synthetic books, balances, and fills for all eight signals. The report keeps historical results and synthetic execution in separate sections.

The native scoped account reads have their own four-request-per-second pacing lane. Order mutations and order-specific reconciliation keep their configured lane. Account ownership, order ID tracking and the entry freshness window remain in force. Broker or exchange compatibility beyond observed evidence must be verified before releasing the candidate. [Dhan API rate limits](https://dhan.co/support/platforms/dhanhq-api/what-are-the-api-rate-limits-for-dhan/)

ARES continues checking each signal's executable book, account scope and fresh capital before dispatch. Signed manual LIVE controls remain available.

## Multi-provider operation

The private settings and verified private-channel record continue to identify Spanquant.
The optional secondary source in `providers.toml` is pinned to Trade With Jitu,
enabled with a one-lot default. It uses the same authenticated Telegram client and has a separate history cursor. The provider
checkbox pauses entries while capture and open-position management continue. The
terminal mode and lot selector belong to Spanquant. An explicitly selected SHADOW
mode persists until a signed LIVE request passes the existing gates. Global pause and
emergency controls cover both sources.

Jitu is SHADOW only. It records messages and parent links in the same SQLite ledger.
The simulations table holds paper entries and exits outside the broker order queue.
The supported explicit plan grammar is illustrated by this synthetic example.

    BUY NIFTY PE 25550 EXPIRY 2026-12-29 ENTRY 120 TARGET 135 SL 112

SENSEX uses its own BSE F&O master index and packet segment. For a complete
structured Jitu plan with no expiry, SHADOW uses the nearest eligible expiry from
that index and records the assumption in the entry message outcome. An explicit
expiry always takes precedence. Missing strikes never roll to a later expiry.
Jitu SHADOW uses research assumptions recorded with the message. A missing
index uses the strike and side in the eligible master, with recent unambiguous
same-session context (90 minutes) to resolve ties. An explicit strike direction
wins over conflicting side commentary. Identical-text edits are archived without
changing the plan. Material changes to a pending root plan block it. Historical
and recovered Jitu entry messages are audit-only; do not replay them as new
entries. For rejection, require a completed green one-minute option LTP candle
closing above the entry. For timed calls, 10:04 denotes the candle
ending at 10:05 IST. The first eligible full minute cannot start before 10:05 or
before the signal was received. Only
observed samples contribute; a candle must begin within its first five seconds,
have coverage through at least second 55, and be followed by the next minute.
Exchange timestamps use the same five-second future-skew allowance as the Dhan
Full feed, while stale and out-of-order samples and excessive gaps remain fenced.
The close is the reference and a fresh ask with sufficient depth is the simulated
fill. Complete ordinary limit plans retain their price cap. Missing stops use the candle low.
Explicit provider stops take priority even when a candle low is offered.
Relative stops use the simulated fill. Jitu SHADOW Model C keeps explicit
targets. For targetless trades, R is the initial fill-to-stop distance.
A completed one-minute option close at or above +2R raises the stop to
at least breakeven. Trail 2R behind the highest completed close, including
the activation close, without loosening a tighter stop.
Cancellation voids a pending entry. Price reports and one-lot partial instructions
do not close trades. Full exits use available bids at stop, target, explicit close,
emergency or session square-off. An insufficient bid leaves an exit pending; do
not infer a fill without depth. Restart blocks armed or candle-waiting entries and
rebuilds candle aggregation from new observations; existing simulated stops persist.
The native shutdown guard does not hold the collector open for SHADOW-only exposure.
Ambiguous instructions stay in the audit trail.

Dynamic sizing uses a per-entry capital ceiling and the configured TALOS risk and lot
limits. Spanquant LIVE is also bounded by available funds and the selected lot count.
Settings changes are signed through the existing local command queue. Sizing is
captured at admission and cannot resize an existing position. Analytics can combine
providers within a mode. LIVE totals never include simulations.

### Research transport priority

The shared feed reserves active and warm Spanquant contracts before adding any
research subscriptions. Under pressure, Jitu coverage can be lost. Released slots
are unsubscribed across both exchanges before new primary subscriptions are sent.
Shared NSE books are subscribed once.

Jitu receives pushes through a bounded 256-item inbox. Research yields for 100 ms
after primary messages. Overflow is logged and missed revisions may be unavailable.
Jitu history scans run outside 09:00–15:35 IST at minute intervals with separate
backoff. Identity verification still runs on connection. Spanquant retains its
existing recovery interval. Shared transport outages can still affect both sources.
The Full-feed recorder is scoped to owned LIVE trades and NIFTY index ticks, not
a complete Jitu tick archive.
Historical candle replay and mock regressions are not proof of executable fills.

Analytics counts distinct posts by publication date, excluding deletion events and
repeat revisions. Only root instructions count as candidates. Ambiguous or blocked
candidates do not create fills. SHADOW entries and realized gross P&L use their own
entry and exit dates.
