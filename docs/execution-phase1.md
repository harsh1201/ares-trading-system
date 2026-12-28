# Native execution Phase 1 candidate

Historical engineering record for the Phase 1 candidate based on Git commit `8948b72`. The metrics and approval wording below describe that review, not current production or LIVE eligibility. For the maintained operating rules, see the [README](../README.md).

## Dhan request budgets

Dhan publishes 10 order requests per second and 20 non-trading requests per second. Its placement guidance adds 250 per minute, 1,000 per hour and 7,000 per day. Data and quote limits are 5 and 1 per second, respectively. The existing per-order modification guard remains 25. The official orders reference documents order-detail, correlation and trade-book GETs, and the funds reference documents `GET /fundlimit`. The sources do not specify endpoint-by-endpoint inclusion of these GETs in the longer placement windows or account-specific limits shared with other applications. Confirm that classification with Dhan before LIVE use. [Rate categories](https://dhan.co/support/platforms/dhanhq-api/what-are-the-api-rate-limits-for-dhan/) · [Placement windows](https://dhan.co/support/platforms/dhanhq-api/how-many-orders-can-i-placed-using-dhan-api/) · [Order and trade endpoints](https://github.com/dhan-oss/dhanhq-skills/blob/main/skills/dhanhq/references/orders.md) · [Funds](https://github.com/dhan-oss/dhanhq-skills/blob/main/skills/dhanhq/references/funds.md) · [Modification limit](https://dhan.co/support/platforms/dhanhq-api/can-i-modify-orders-using-dhan-s-api-and-if-so-how-many-modifications-are-permitted-per-order/)

The native client retains the existing ceiling of six combined request starts per rolling second, four scope reads per second and two mutation starts per second. It spaces each critical read class at the previous general rate, and charges all mutations conservatively against the placement windows. Eligible protective mutations go first. Owned order and safety-critical account reads normally precede fresh entries, routine scope and health. An eligible waiter outside the protective mutation tier ages ahead of other ordinary work after 2.02 seconds. When a different eligible waiter is selected, a bounded recheck prevents mutual deferral. The scheduler does not preempt in-flight work or bypass the engine's serialization lock. The scheduler selects, runs the synchronous durable send fence and charges the request in one event-loop turn before returning. A veto consumes no slot. The broker starts HTTP without another scheduling point. The aggregate window includes a 10 ms scheduling margin. Scope successes are sampled at 1 in 64, with slow and failed requests recorded. The budgets apply to one process and restart with it. They cannot enforce account-wide limits across external clients or infer wire-arrival spacing at Dhan. A 429 or timeout follows the existing fail-closed path. The scheduler adds no retries.

## Evidence and replay

Order alerts carry the broker order ID for passive timing and wake REST reconciliation. They cannot create fills. The same-cycle exit optimization retains the pre-cancel signed positions guard. After the original stop has been verified terminal and fills accounted for, it reads regular orders and Super Orders before taking the signed positions snapshot. For a single unambiguous full exit, the last positions snapshot supplies both reconciliation and the final signed-quantity check. It is confined to the same serialized decision, with a 250 ms maximum age and ownership recheck. Other cases retain the independent positions read. Quotes are still reread after the quantity check and the final send callback still fences the order.

`scripts/benchmark-execution-phase1.py` runs the four retained 17 December execution paths with their captured quote and fill inputs, a 60 ms mock RTT, fresh quote updates and a compressed trade lifetime. It runs the same engine entry points on the baseline and candidate and records outgoing mock terms and transport counts. Set `PYTHONPATH` to the selected revision's `src` and `tests` directories, then invoke the candidate script with a fresh disposable output directory. No production ledger, credentials or network connection is needed. The replay measures local scheduling under those assumptions. Exchange publication delays, account throttles, other clients and WebSocket RTT are outside the simulation.

| Four-trade median, milliseconds | Baseline | Candidate |
|---|---:|---:|
| Receipt to BUY dispatch | 585 | 143 |
| BUY dispatch to fill observation | 1,070 | 188 |
| Observed fill to SL dispatch | 581 | 828 |
| Mock broker fill to SL dispatch | 1,585 | 955 |
| Observed fill to confirmed SL | 1,147 | 964 |
| Confirmed cancel to SELL dispatch | 829 | 823 |
| Exit trigger to reconciled flat | 3,113 | 1,950 |

The replay sent 100 versus 96 HTTP requests, with positions reads down from 24 to 20. Both peaked at six starts in a rolling second. The candidate's shortest observed mutation spacing was 949 ms. Order terms matched after excluding per-run identifiers. Faster fill observation moves the observation clock earlier, so observed-fill-to-SL-dispatch increased even as mock-execution-to-SL-dispatch improved. The aggregate envelope and remaining scoped verification limited the improvement inside the confirmed-cancel interval.
