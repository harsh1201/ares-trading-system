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

The native ledger keeps permitted Telegram revisions received within the retention window, including edits. Deletion creates an audit event without closing a trade. SHADOW redacts deleted and expired content. Protected posts and already expired history are metadata only.

Independent SHADOW management requires `product = "INTRADAY"`, `independent_exit = true`, and explicit IST entry and square-off times. A fresh Dhan Full WebSocket book triggers a full simulated exit when the best bid reaches option T1 or falls to the active option SL. Executable bid and available depth determine the simulated fill. Explicit option-premium stops only tighten. T2, ATR calculations, and model bookings do not place orders. The configured 15:00 IST entry cutoff and 15:10 IST square-off precede Dhan's published derivatives intraday times. An unavailable book can leave an exit pending. The ledger blocks new entries on later days until older managed exposure is resolved.

The ARES collector recovery task checks the configured profile every minute. It reuses the launcher lock and process identity records. The collector restores the ledger and subscriptions before admitting a new order. Interrupted exits reconcile under their original correlation IDs.

`scripts/connected.ps1 -Action schedule-market -Native` registers the 08:30 IST startup check. ARES uses the NSE F&O calendar to identify trading sessions. The corresponding `schedule-recovery -Native` action registers one-minute recovery. Both accept `-SchedulerShell` with the path to a durable PowerShell 7 installation and `-SchedulerLogon`. Use a noninteractive registration only after confirming that its Windows identity can access the project and reach Dhan. Interactive registrations require Windows sign-in. Existing task names include `Connected SHADOW` for both profiles. Verify the native action arguments and logon mode in Task Scheduler.

The scheduled `connected-shadow` runtime stays read-only. The separate `connected-native` entry point uses an approved Dhan account and a separate account-bound ARES ledger. It refuses promotion of the recorded SHADOW account. The native dashboard defaults to the MOM LIVE performance records. The original SHADOW ledger remains available through account selection. The dashboard shows the collector's confirmed runtime mode and admission gate. The local defaults leave the native path disabled.

Set the native `[live]` and `[runtime]` overrides in `data/private/native.toml`. Select `dedicated_account = true` for an exclusive account or `exclusive_intraday = true` when the account holder reserves NSE F&O INTRADAY for ARES. The INTRADAY scope checks positions, regular orders and parked Super Order legs. External MARGIN activity stays outside ARES ownership. Shared account funds and product conversions remain account-level risks.

The native launcher reads the credential provisioned by the external Dhan Token Manager from `data/private/.env.native`. The collector reloads the provisioned file when it changes. LIVE requires the persistent account approval, TALOS regular-stop payload approval, broker authentication and order access, verified ownership, Telegram readiness and an executable option book. The TALOS path uses exclusive INTRADAY scope and the existing account binding.

Native execution uses regular DAY LIMIT orders. It reads available capital before sending the first BUY and sizes fixed lots or 4% risk at the maximum chase price. It cancels and verifies a working order before another BUY attempt. The first confirmed exposure receives a DAY SELL SL-LIMIT with a ₹2 trigger-to-limit gap. One verified failure can be retried. Two failed placements initiate a bounded emergency DAY LIMIT exit.

Spanquant TALOS books T1 on a fresh option bid at or above nominal option T1 or an authenticated T1 update (including spot). One lot exits completely. For multiple lots the existing nearest-whole-lot half allocation uses ties to even, minimum one. The existing SL is reduced and verified before a partial sale. Only fully reconciled tranche fills activate the fixed floor: tick-round the actual weighted BUY plus half the difference from that BUY to nominal premium T1. For entry 100 and T1 120 the floor is 110, regardless of the tranche sale price. Never loosen stronger protection. A crossed floor requests an owned full exit instead of an invalid stop. There is no automatic peak trail.

A fresh bid at or above nominal option T2 or an authenticated T2 hit requests liquidation of all remaining owned units. A gap to T2 supersedes T1. Reconcile outstanding orders and verify cancellations before selling residual units. T2 is a trigger, not a guaranteed fill price. Provider CLOSED, stronger protective instructions and square-off remain effective. Jitu follows its independent policy.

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

The connected collector writes sanitized JSON lines to `logs/execution.jsonl`. Logs rotate on the first event after 00:00 UTC (05:30 IST), before scheduled trading. Three dated archives are retained alongside the current file. Intraday size no longer triggers rotation.

After a Dhan transport failure, HTTP 408/429/5xx or unavailable account reconciliation, new LIVE BUYs require two consecutive verified reconciliations within the existing freshness window. A failed cycle or stale first result resets the sequence. The pending recovery flag survives restart, but a previous process’s first success does not count. This extra check applies to entries only. Existing positions retain their original protection and exit checks.

For uncovered TALOS exposure without working or uncertain LIVE orders, the collector overlaps the positions, regular orders and Super Order reads under the same request-start limits and execution lock. All three checks and the ownership comparison must succeed. An ambiguous submission is reconciled by its original correlation ID before any further action.
The dashboard diagnostics show the process revision and session, independent Telegram push and history evidence, the order-update stream, last broker reconciliation and dispatcher progress, and unresolved exits. Protection-gap duration is measured from observed broker evidence and cannot establish the exact exchange-side gap.

The native collector records usable Full-feed books for owned LIVE intents and positions and the NIFTY ticks it already receives. Capture files are append-only JSONL under `data/private/market-capture/YYYY-MM-DD` using the IST session date. Each row carries UTC and monotonic receipt time and a run ID. Option book rows link to native ledger trade IDs and give the top bid and ask, their available sizes and LTP. An exit at the best bid is only supported to the displayed quantity. Feed gaps, stale or unusable books, sequence drops and unclean restarts are recorded. A missing-quote interval is closed by the next usable observation or scope change. A process killed while recording can lose the last queued observations and leave a torn final line.

The collector appends to an 8,192-record in-memory queue. A daemon writer handles all storage, rolls 8 MiB segments and prunes recorder files to 30 calendar days and 512 MiB. A full queue or a failed disk write drops capture records. The writer retries storage without holding up the collector. No extra broker subscription or request is needed. Monitor research coverage using the recorded gaps and drops.

For offline analysis, run `python -m ares.market_research YYYY-MM-DD` from the project environment. It emits the capture stream plus read-only ledger links for signal, trade, order and fill IDs. Use the fill timestamps to align actual exposure with the books. The joined trade facts include subsequent fills, so use observed timestamps when evaluating a decision that would have been made in real time.

Native `reconciliation_cycle` records the UTC start and elapsed time of each cycle, including incomplete cycles. `live_readiness_transition` records the exact gate reason and the previous sampled state's duration at the configured control interval. Correlate `entry_dispatch_wait` and `order_dispatch` by order correlation to see blocker changes and time since durable admission. A retired entry records its final cause.

For a new WebSocket subscription, `market_first_executable_quote` measures from the start of the send for that contract to the first valid book accepted by the quote cache. A cached book from an existing subscription has no new subscription sample. Match `broker_snapshot` events by trade and process lifetime. Subtract the monotonic timestamp of a BUY fill observation from the first working SL snapshot covering the residual to measure entry-to-protection. Subtract a zero-fill terminal stop cancellation observation from a later confirmed exit fill observation for the same trade to measure cancellation-to-exit. Use the fill-to-flat observation for a full exit. Missing events and observations across a restart cannot supply a duration.

A bounded Telegram history poll accounts for retained messages missing from push delivery. A recovered entry must meet the same freshness and admission rules as a push entry. A recovered closure may arrive after the freshness window. It requires a verified sender, an explicit signal ID and a matching active lifecycle with a closure published after entry. The history cursor scans newer message IDs. If push delivery misses an edit to a message at or below the cursor, the history poll can miss it too. Posts deleted before either delivery path saw them cannot be recovered. Channel inactivity alone is not evidence of a delivery failure.

## Native session rollover and exposure recovery

For an unresolved normal-order BUY fully offset by a separately identified manual MARKET SELL, keep entries paused and use `python -m ares.manual_exit ORIGINAL_CORRELATION BUY_ORDER_ID MANUAL_SELL_ORDER_ID` for a read-only dry run. The command requires the bound exclusive INTRADAY account, a pending close for the original trade, exact matching fills and confirmed broker flatness. While the collector is stopped, append `--apply` to record the broker fills and manual attribution in one ledger transaction. The engine lock prevents concurrent collection during the write. Confirm ledger and broker flatness before restarting and resuming.

For standing native authorization, set `normal_live_verified = true`, `native_startup_live = true` and `native_unattended = true` in the native runtime policy. Remove the three rollout dates and the pinned LIVE expiry. ARES selects the nearest eligible NIFTY expiry from the verified master, including expiry-day contracts. Existing trades keep their original instrument IDs. On regular trading days, LIVE can activate at 09:15 IST once the preflight and readiness gates pass. A bounded set of strikes near the fresh NIFTY index tick supplies the initial option books. The Spanquant fixed size determines startup depth. Dedicated funds requires at least one lot of depth and checks the full quantity at dispatch.

ARES revalidates the NSE F&O calendar hourly during the scheduled session window and retries failures every five minutes. Temporary fetch failures retain the last verified calendar for up to 24 hours. New LIVE entries are blocked once that evidence expires. The bundled 2026 calendar includes the published November 8 special opening. Special sessions require confirmed hours. [NSE/FAOP/71777](https://nsearchives.nseindia.com/content/circulars/FAOP71777.pdf) · [NSE/FAOP/76940](https://archives.nseindia.com/content/circulars/FAOP76940.pdf)

Initial native deployment runs preflight and requires both ledgers flat. Recovery of an already deployed native profile reconciles the bound account and original correlation IDs, including when the entry mode is SHADOW. At 15:30 IST the automatic order window closes. Read-only reconciliation continues for unresolved same-day and earlier positions, and the dashboard surfaces the operator-recovery alert. Restart preserves the ownership and outstanding mutation evidence. Follow the original correlation IDs and verify broker orders, fills and positions before attributing any broker-side square-off or manual close. A zero position snapshot alone cannot attribute the fill. Prior-session exposure blocks new LIVE admission.

If a position or order survives square-off, keep ARES paused and available for reconciliation. In Dhan, verify the owned order IDs, BUY and SELL fills, net NSE F&O INTRADAY quantity, and protective-order statuses against the ARES ledger. Coordinate any residual close or cancellation with Dhan support, especially when a leg is working, a fill is uncertain, or the contract has expired. Confirm the protective order is terminal before treating an exit as complete. An old Super Order also requires checking its linked legs. Leave external orders and MARGIN positions outside this procedure. Resume only when broker and ledger evidence agree and the owned quantity and pending legs are resolved. Preserve the ledger and correlation IDs. [Dhan manual exit and linked legs](https://dhan.co/support/orders-and-positions/super-orders-on-dhan/can-i-manually-exit-the-position-created-by-a-super-order/)

## Dhan credential ownership

The setup command only authenticates Telegram with already provisioned API settings. Legacy Dhan onboarding is disabled. Missing master lot sizes invalidate the master even if a legacy profile specifies a fallback.

The external Dhan Token Manager is solely responsible for generating, renewing, revoking, replacing, and modifying the credential. For credential handling, ARES may consume the provisioned credential and perform read-only authentication and connectivity checks. Never call credential renewal endpoints, write to the credential file, or modify or interfere with the Token Manager.

During startup, preflight, audits, debugging, and recovery, report authentication failures or upcoming expiry to the operator and leave credential management to the Token Manager. Keep the existing readiness gates in force. After the Token Manager restores access, verify it with the existing read-only preflight.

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

`python scripts/replay-live-session.py ORIGINAL_ARES_ROOT NEW_REPLAY_DIRECTORY` reads the 15 December capture and creates disposable SQLite ledgers with simulated transport. Historical BUY and SELL evidence comes from confirmed records. A reproduces recorded boundaries, B runs the previous remediation, and C evaluates parity at the same boundaries with and without the historical pauses. D uses synthetic books, balances, and fills for all eight signals. The report keeps historical results and synthetic execution in separate sections.

The native scoped account reads have their own four-request-per-second pacing lane. Order mutations and order-specific reconciliation keep their configured lane. Account ownership, order ID tracking and the entry freshness window remain in force. Broker or exchange compatibility beyond observed evidence must be verified before releasing the candidate. [Dhan API rate limits](https://dhan.co/support/platforms/dhanhq-api/what-are-the-api-rate-limits-for-dhan/)

ARES continues checking each signal's executable book, account scope and fresh capital before dispatch. Signed manual LIVE controls remain available.

## Provider development branch

The private settings and verified private-channel record continue to identify Spanquant.
The optional public source in `providers.toml` is pinned to Trade With Jitu. It uses the
same authenticated Telegram client and has a separate history cursor. The provider
checkbox pauses entries while capture and open-position management continue. The
terminal mode belongs to Spanquant. Each provider has one sizing control. An explicitly selected SHADOW
mode persists until a signed LIVE request passes the existing gates. Global pause and
emergency controls cover both sources.

Jitu is SHADOW only. It records messages and parent links in the same SQLite ledger.
The simulations table holds paper entries and exits outside the broker order queue.
The isolated NSE route is authorization-locked in source. Dashboard controls
cannot grant permission. Only mocked transports exercise the one-lot path.
It uses TALOS intents, broker-fill protection, reconciliation and recovery,
with one active Jitu trade and no shared LIVE contract across providers.
SENSEX remains simulated. Routed plans carry no simulated P&L.

A fresh authenticated risk-free reply tightens the matching trade to its
actual entry or retains a higher stop. A crossed floor requests a full exit.
The initial Model C distance is unchanged. An SL report is informational.

Entry candles need an observed trade in the first exchange second. A new
exchange minute can be buffered up to five seconds ahead of local time.
Both clocks must cross the boundary before action. The bounded recorder
writes jitu_quote (exchange epoch, UTC receipt, monotonic time, LTP and book)
and jitu_bar (thread, first/last samples, observed levels and decision).
These observations cannot establish the exchange's first tick when the feed
omits it. Reconcile them with historical candles before LIVE authorization.

The supported explicit plan grammar is illustrated by this synthetic example.

    BUY NIFTY PE 25550 EXPIRY 2026-12-29 ENTRY 120 TARGET 135 SL 112

SENSEX uses its own BSE F&O master index and packet segment. For a complete
structured Jitu plan with no expiry, SHADOW uses the nearest eligible expiry from
that index and records the assumption in the entry message outcome. An explicit
expiry always takes precedence. Missing strikes never roll to a later expiry.
Jitu SHADOW uses research assumptions recorded with the message. A missing
index uses the strike and side in the eligible master, with recent unambiguous
same-session context (90 minutes) to resolve ties. An explicit strike direction
wins over conflicting side commentary. Identical edits are archived without
changing the plan. For rejection, require a completed green one-minute option
LTP candle closing above the entry. For timed calls, 10:04 denotes the candle
ending at 10:05 IST. The first eligible full minute starts at 10:05. Only
observed samples contribute. Gaps can prevent confirmation. The close is the
reference and a fresh ask with sufficient depth is the simulated fill. Complete
ordinary limit plans retain their price cap. Missing stops use the candle low.
Explicit provider stops take priority even when a candle low is offered.
Relative stops use the simulated fill. Jitu SHADOW Model C keeps explicit
targets. For targetless trades, R is the initial fill-to-stop distance.
A completed one-minute option close at or above +2R raises the stop to
at least breakeven. Trail 2R behind the highest completed close, including
the activation close, without loosening a tighter stop.
Cancellation voids a pending entry. Price reports and
one-lot partial instructions do not close trades. Full exits use available
bids at stop, target, explicit close, emergency or session square-off.
Ambiguous instructions stay in the audit trail.

### Provider sizing and reporting

Each row applies a signed change to its own entry permissions and size. Spanquant defaults to two fixed lots and Jitu to one SHADOW lot. Fixed lots uses the contract lot size. Spanquant Dedicated funds is adjustable from ₹25,000 to ₹200,000 in the dashboard; its rupee cap is shared across that provider’s open positions and reserved BUY quantities, then further capped by available Dhan funds and existing risk controls. Jitu sizing remains independent. On a verified flat shutdown, loopback dashboard sizing edits save directly for the next collector start; entry permissions remain unavailable while the collector is offline. Switching to funds removes the old fixed ceiling. Legacy Spanquant overrides are retired on the first provider change. Existing positions keep their quantities.

LIVE admission checks fresh executable depth, broker funds, the configured risk allowance and lot cap. A priced reservation covers the maximum chase cost. Unsettled LIVE BUYs block new dispatch across the account. SHADOW uses simulated capital and available book depth, with no claim on broker cash. Neither sizing mode grants Jitu LIVE authority. The separate NIFTY gate still caps a future authorized order at one lot.

Overview shows provider results separately. Analytics combines providers only within the selected execution mode. LIVE gross P&L uses confirmed fills. SHADOW results are simulated. The dashboard does not estimate charges or net P&L.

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

Analytics counts distinct posts by publication date, excluding deletion events and
repeat revisions. Only root instructions count as candidates. Ambiguous or blocked
candidates do not create fills. SHADOW entries and realized gross P&L use their own
entry and exit dates.
