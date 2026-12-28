# TALOS production acceptance audit (historical)

This preserves the original December 15–16 acceptance audit and its contemporaneous evidence limits. Its verdict below is not the standing production authorization or the current runtime state. See [current operating rules](talos-parity.md) and the [README runbook](../README.md); market-session readiness still requires fresh evidence.

## Original verdict

**LIVE acceptance is blocked.** The reviewed code has stronger order ownership, recovery visibility and audit coverage. No available evidence establishes the native account's regular STOP_LOSS amendment behavior or proves order safety under all exchange interleavings. The broker-verification gate remains required. This review used the supplied Problem Brief, ADR and Coding Agent Prompt, the existing repository, official Dhan material, and retained sanitized evidence. The separate TALOS checkout was unavailable.

## Confirmed defects and corrections

| Confirmed in the original candidate | Correction and evidence |
|---|---|
| The 15:30 IST/same-day mutation restriction returned without a specific unresolved-exposure warning. A broker scope match could be displayed while an outstanding trade still needed recovery. | The engine publishes and logs an operator-recovery alert for surviving trades after cutoff or across sessions. REST reconciliation continues using the original order IDs. The dashboard displays the alert separately from account reconciliation. The after-close regression exercises both clocks. |
| A definitive stop amendment rejection followed by a failed GET could leave the old tuple in indefinite pending state. A first T1 pre-shrink rejected against a fully covering stop could wedge the tranche indefinitely. | Journal the definitive rejection before reading back. Recover on verified old terms after a later successful GET. Stop the rejected first tranche with the intact protective stop, leave T1 unhandled and display the intervention reason. An uncertain transport failure still fences mutations. |
| Attempt budget and exit seed were written at intent creation, even when the send callback subsequently suppressed the order. The first exit limit also used a bid sampled before the positions request. | Stamp attempt and price within the durable dispatch transition. Refresh the executable bid after the scoped positions check before calculating the initial limit. Existing retries retain the documented step and floor. |
| After a partially filled BUY acquired full protection for its current fills, entry readiness could permit another BUY while the first still had an unsettled remainder. | Gate a new native BUY until any submitted native BUY reaches a settled terminal state. Re-read funds on each fresh entry. The partial-working-BUY regression verifies the admission blocker. |
| Integer coercion could truncate an unexpected fractional broker position to zero or understate a fill. | Reject fractional, nonfinite and Boolean quantities before interpreting scope or trades. Tests exercise both positions read paths using malformed broker data. |
| Reconciliation rewrote unchanged cumulative order and fill observations on each poll. Native latency lacked the observations used by the dashboard. | Skip unchanged stable snapshots after validating cumulative fills. Record local receipt-to-dispatch, dispatch-to-first observed fill, observed BUY-to-full protection and exit-to-observed flat timing where evidence exists. These timings are observer measurements. |
| The dashboard described the old T2 sale and used legacy runner stop fields. Dynamic sizing could show a stale editable lot control while the backend policy was already dynamic. | Display actual fixed or dynamic configuration and effective lots, readiness, broker gate, owned and protected units, stop trigger/limit, T1 fill count, BE, floor, ATR target, exit attempt and amendment, and realized/open gross P&L. Expired reconciliation evidence no longer presents a stop as confirmed. Preserve routine loopback controls and privilege checks. |

## Requirement-level acceptance

PASS refers to the stated software behavior under repository evidence. PARTIAL identifies an implemented path with a coverage or semantic gap. UNVERIFIED identifies missing external evidence.

| Requirement | Result | Verification and boundary |
|---|---|---|
| Parser T1, T2_HIT/T2_REACHED, T2_TOUCHED and optional SL suffixes | PASS | Supported targets and observational touch events are covered by the replay and parser tests. |
| ATR activation/tightening variants and terminal action aliases | PASS | Parameterized parser tests exercise activation, tightening text, terminal statuses and scored action forms. |
| Authenticated delayed updates, message age and original lifecycle match | PASS | Delayed owned T1 fixture remains actionable. Entry freshness, trusted origin and persisted trade boundaries remain enforced. |
| Duplicate and out-of-order lifecycle events | PARTIAL | Durable highest milestone, timestamps and broker trigger prevent ordinary regressions. Coverage does not enumerate every cross-source event interleaving. |
| Entry anchor, dip guard, 3 points / 5% / 15% maximum price and T1 minus one tick | PARTIAL | Bounds and half-up formula match the supplied ADR test cases. The Telegram Option Entry anchor and fresh LTP mapping still need external TALOS source confirmation. |
| Entry +₹1.50 seed, 1.5-second watchdog, +₹1 step and two retries | PARTIAL | Config and zero-fill retry behavior match. REST pacing and scope verification can delay individual observations beyond the ADR's 250 ms polling target. |
| Stage 1 fixed lots, 65 default, Stage 2 4%, risk from chase ceiling and optional cap | PASS | Exact arithmetic, default settings, malformed funds and positive capacity tests. Platform lot and freeze handling remain an external release dependency. |
| Capital isolation between signals | PARTIAL | Single mutation cycle and unsettled BUY admission fence cover the discovered overlapping remainder. The portable evidence does not establish Dhan fundlimit propagation timing after a terminal fill. |
| Entry partial fill, late fill and original correlation | PASS | Partial-cancel uncertainty keeps the original correlation, protects observed units and resizes on more verified fills. |
| SL ₹2 gap and tick rounding, one retry after verified failure, emergency DAY sell | PASS | Formula and two-rejection fixture exercised. Emergency completion remains liquidity dependent. |
| In-place SL edit, current/pending tuple recovery and stop fill without second sell | PASS | Same-ID mock tests cover lost ack, pending/committed/definitively rejected amendment and wick fill. External broker semantics are separate below. |
| T1 dual trigger, lot rounding, pre-shrink, zero/partial recovery and BE | PASS | Confirmed full-pending stop before SELL, conserved units under fixtures, and weighted fill BE. Partial non-multiple venue rules remain unverified. |
| One-lot default and optional BE hold | PASS | Both configured policies exercised. |
| T2 promotion and no runner liquidation | PASS | Fixtures exercise distinct T2 milestone, floor and higher ATR. |
| Option ATR monotonicity and fallback | PARTIAL | Confirmed moves never lower the current stop, pre-T2 one-lot gate and higher-ATR rejection fallback are tested. There is no guarantee of same-cycle broker completion through a paced, asynchronous edit. |
| Full exit cancel fence and DAY price / 3-second threshold / ₹1.50 retries | PARTIAL | Pricing and bounded retry state verified. Rapid gap matching, pending triggered broker order representation and precise observation bounds remain unverified. |
| Cancel and PUT failure, exhausted budget and orphan recovery | PARTIAL | Explicit persisted fences, cap at 25 attempts and watched orphans. A genuinely ambiguous old amendment or unconfirmed cancellation may still require operator attribution. |
| Same-contract concurrency, manual exit and external reductions | PARTIAL | Per-trade order identity and signed scope validation remain. Verified sole-owner external reductions can resize or cancel a stop. Multiple possible owners require fill attribution. |
| Restart at mutation boundaries | PARTIAL | Durable SENDING/pending state, original IDs and unresolved SELL restart covered. A complete crash-cut proof for every transport/SQLite interleaving is unavailable. |
| Failed square-off, after 15:30 and restart next day | PARTIAL | Continued reconciliation and explicit operator alert. The dated exchange mutation window still prohibits automatic placement or amendment outside it. |
| Flatness checks | PARTIAL | Fractional evidence now rejects rather than truncating. Launcher combines ledger state, orders, position and linked-order checks. Distributed broker snapshots and external intervention cannot prove atomic flatness. |
| Dashboard controls, status, stop and P&L | PASS | Streamlit AppTest covers protected and pending rows, dynamic lot interlock, and existing loopback / privilege tests. Screenshots use a synthetic ledger. |

## Dhan contract evidence

| Contract | Verification |
|---|---|
| Regular order PUT | DOCUMENTED for pending orders. Official SDK sends order ID, order type, leg name, quantity, limit, trigger, disclosure and validity. The ADR payload is exercised using mock transport. [Official SDK](https://github.com/dhan-oss/DhanHQ-py/blob/main/src/dhanhq/_order.py) |
| ENTRY_LEG | UNVERIFIED on native regular STOP_LOSS. Dhan's regular order example describes the leg field as conditional for BO/CO and shows an empty value. The ADR says ENTRY_LEG. Retain the release gate rather than selecting another wire value. [Official regular order reference](https://dhanhq.co/docs/v1/orders/#order-modification) |
| Partial or triggered STOP_LOSS | SIMULATED using total quantity = filled plus desired working units per ADR. Official SDK passes quantity through. Regular partial and triggered amendment shape, including possible LIMIT representation after trigger, remain UNVERIFIED. A triggered limit can rest unfilled. [SDK](https://github.com/dhan-oss/DhanHQ-py/blob/main/src/dhanhq/_order.py) · [Dhan stop-limit behavior](https://dhan.co/support/orders-and-positions/order-placement-and-modifications/how-does-the-stop-loss-limit-order-works/) |
| Order detail, trades, statuses | OBSERVED sanitized singleton order detail, correlation results and fill arrays. Fixtures for ordinary working/terminal statuses and cancellation races. Triggered product/type variations remain UNVERIFIED; unknown identity or terms keep reconciliation fenced. [Orders reference](https://docs.dhanhq.co/api/v2/orders/) |
| Funds | OBSERVED in the retained matching-account read-only capture as positive top-level availabelBalance. Tests cover availableBalance fallback and malformed values. This does not measure reservation propagation. [Funds reference](https://docs.dhanhq.co/api/v2/funds/) |
| Limits | DOCUMENTED order ceilings 10/sec, 250/min, 1,000/hr and 7,000/day, and at most 25 modifications/order. Local pacing and modification fencing are exercised. Full rolling broker-account limits under mixed external traffic are UNVERIFIED. [Order ceilings](https://dhan.co/support/platforms/dhanhq-api/how-many-orders-can-i-placed-using-dhan-api/) · [Modification cap](https://dhan.co/support/platforms/dhanhq-api/can-i-modify-orders-using-dhan-s-api-and-if-so-how-many-modifications-are-permitted-per-order/) |
| Tick, price bands and freeze | DOCUMENTED instrument tick units and exchange freeze rejection. ARES uses its instrument master, with native NIFTY lot fallback. Account-specific limits, permissible SL bands and off-lot exposure remain UNVERIFIED; the parity engine does not infer slicing. [Tick units](https://dhan.co/support/platforms/dhanhq-api/in-what-unit-is-the-tick-size-provided-in-the-scrip-master/) · [Freeze limit](https://dhan.co/support/orders-and-positions/order-rejections/why-was-my-order-rejected-with-freeze-quantity-exceeded-what-does-this-mean/) |
| DAY order execution and cancellation | DOCUMENTED DAY validity and cancel endpoint. Recorded 15 December IOC attempts remain historical; parity DAY chase, late fills and cancel-time mutations are SIMULATED. Exchange matching is UNVERIFIED. [Order reference](https://docs.dhanhq.co/api/v2/orders/) |

## Verification and performance

- Ruff formatting and lint, mypy, and 235 pytest cases passed. Targeted fixtures exercised after-window exposure, rejection followed by a failing read, signed quantity defense, unsettled BUY admission and dashboard configuration.
- Disposable migration rehearsal ran twice from each of 18d570d and e859908, preserving order/fill identities and the pause. Integrity and foreign keys passed.
- 15 December scenarios A through D completed, with paused and unpaused C variants. The #9312 and #7513 historical failure paths retain their separate evidence. Historical gross is −₹3,419 before charges. All eight synthetic D trades ended flat. D includes native POST, PUT and DELETE transitions through the actual engine. Simulated prices and fills remain confined to the synthetic report.
- The same scenario tape, poll counts and 5 ms artificial API delay were used for each revision. Medians include Python, SQLite, scheduling and mock transport. SQL writes count traced mutation statements, including insert attempts. Wall-clock runs are samples and do not predict live broker latency.

| Phase | Samples | Median ms before → after | Median REST calls | Median SQLite writes before → after |
|---|---:|---:|---:|---:|
| Entry | 8 | 101.61 → 62.56 | 5 | 8 → 9 |
| Protection | 8 | 337.64 → 224.07 | 18 | 35 → 33 |
| T1 through T2 | 6 | 669.61 → 581.36 | 47 | 98 → 80 |
| Urgent exit | 8 | 794.60 → 694.07 | 44 | 78 → 77 |

The README remains the operator runbook. The TALOS lifecycle reference is [TALOS native execution](talos-parity.md), and the architecture page describes ownership and ingestion. Historical incident records were preserved.

Automatic LIVE release awaits the regular stop wire contract, triggered/partial amendment and cancellation evidence, venue quantity and price constraints, and upstream confirmation of the Telegram entry anchor. Moving beyond the configured mutation window would also require broker-supported session handling and acceptance evidence. An operator must reconcile unresolved exposure outside that window.

The audit above is historical. Follow-up regressions cover the rejected-amendment budget across restart, signed resume-to-LIVE, and dated automatic activation after executable quotes. Account-specific broker execution evidence remains pending.
