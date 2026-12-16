# Windows paper-only acceptance

**Dec 14, 2026 · IST**

The Windows runs used temporary SQLite copies. The original `research-demo.sqlite` kept SHA-256 `7f52805b83e5ffeb8bbe4d42916281779ee2adfded4f34f210b43bd833ac8239`.

| Acceptance area | Result | Evidence and remaining blocker |
|---|---|---|
| Windows offline regression | **PASS** | In Chrome, Data Library opened 896 Dec 10 bars and 895 Dec 11 bars with zero internal gaps. Both were eligible at the chosen 23:54 IST cutoff. Multi-session baseline, Strategy Lab and both Offline Paper Replays reproduced **+11.35 / 0.00** per price unit. Both replays closed one trade and reopened after the source rows were removed from the copy. Dec 11 matched the full Research Report #1 ledger and input SHA-256 `b200671d87f5721ca90eaf5e666e2e42df2934b47a4e30c99eb34ef8511fb867`. |
| Fake-feed safety | **PASS** | Windows Chrome and a local fake clock/feed verified manual Start, a simulated buy at `09:04:02` and cutoff exit at `09:06:01` for +3.80 per price unit, late and stale packets, wrong contract, loss gate, controlled reconnect and an independent transport disconnect. Stop and missed cutoff preserved unresolved positions. A forced restart reopened the committed buy without resubscribing or filling again. The verified audit downloaded without fixture credentials. |
| Genuine feed/connectivity | **INSUFFICIENT DATA** | The public master resolved the exact contract below. Authentication, entitlement, matching live packets, the uninterrupted window and a separate reconnect still require a user-started session. |
| Genuine fill timing | **INSUFFICIENT DATA** | A natural signal and a qualifying observed fill in a genuine session are required. The fake-feed fill provides engineering evidence only. |
| Fresh strategy validation | **INSUFFICIENT DATA** | The same frozen plan reopened with hash `77a41606d0c6fc33da57706af0e77dbedb9aada2c71c1b9dff0b90720a12c2a1`. Dec 10 supplied one development day and one trade. Dec 11 supplied zero fresh holdout days and zero trades against minimums of two days and one trade. Both dates remain already-seen engineering sessions. |

The offline acceptance used NATGASMINI 375 CE, expiry 2026-12-23, security ID **586795**, close-breakout v1 with lookback 3, cutoff **23:54 IST**, ₹0.10 round-trip fee and ₹0.05 slippage per fill. The Strategy Lab comparison reopened with fingerprint `e4794729bae9a0b96e7c939b563b1b35d5aca52c3fb41454be06cfd3240168f9`. The existing plan definition was reproduced on the copy without changing its settings or widening eligibility.

The final full regression run recorded **93 passed and 1 skipped**. The skipped test requires the optional official Dec 10 Bhavcopy CSV. The audit-export and cross-origin rejection checks also passed targeted reruns.

### Sanitized fake transport trace

The Windows fake harness guarded non-loopback traffic and captured nine outbound subscriptions. Each was the same read-only packet. The trace contained zero order or account-mutation requests and zero non-loopback attempts.

```json
{"transport":"local fake","outbound_subscription_count":9,"outbound_message_shape":[{"InstrumentCount":1,"InstrumentList":[{"ExchangeSegment":"MCX_COMM","SecurityId":"586795"}],"RequestCode":15}],"non_loopback_attempts":0,"observed_order_or_account_mutation_routes":[]}
```

The production path resolves via the detailed public master and uses Dhan’s TLS market ticker socket. Upstream request code 15 subscribes one instrument. The reconnect and Stop controls close or reestablish that market-data connection. [DhanHQ v2 feed SDK](https://github.com/dhan-oss/DhanHQ-py/blob/main/src/dhanhq/marketfeed.py) · [DhanHQ instrument reference](https://github.com/dhan-oss/dhanhq-skills/blob/main/skills/dhanhq/references/instruments.md)

## Genuine-provider plan and remaining checklist

The Dec 14 public master check at **21:42 IST** found NATGASMINI **375 CE**, expiry **2026-12-23**, ID **586795**, `OPTFUT` on MCX. The proposed date is **Tuesday, Dec 15, 2026**. The MCX schedule provides for a normal morning session, subject to any exchange notice. Confirm actual session status and the same active master entry before Start. If the date or contract is unavailable, record a new date and plan before viewing the next attempt. [Dhan detailed master](https://images.dhan.co/api-data/api-scrip-master-detailed.csv) · [MCX hours](https://www.mcxindia.com/market-operations/trading-surveillance) · [MCX holidays](https://www.mcxindia.com/market-operations/trading-surveillance/trading-holidays)

| Item | Predeclared setting |
|---|---|
| Uninterrupted run | Start about **09:45 IST**. Warm-up must finish before **10:00**. Observe exactly **10:00–10:30 IST**, including evidence that the 10:29 bar completed. Set cutoff **10:35 IST** and let the run reach its terminal outcome. |
| Separate reconnect run | Start about **10:40 IST** with cutoff **11:10 IST**. On a connected and warmed feed, use **Test Feed Reconnect** around **10:50 IST**, confirm fresh warm-up before entries, then manually Stop around **11:00** and record the actual time and outcome. |
| Both runs | Same exact contract, confirmed IST session bounds, close-breakout v1 with lookback 3, ₹0.10 round-trip fee, ₹0.05 slippage per fill, ₹20 loss limit per price unit, 20-second max trade age, 5-second observation window. |

1. Configure Dhan credentials in the backend as described in [Dhan configuration and Ubuntu AWS deployment](DEPLOYMENT.md). Launch the isolated database in Windows CMD and open `http://127.0.0.1:8503` in Chrome. Verify the open session, active contract and masked Dhan status. Confirm and click **Start Live Paper**.

   ```cmd
   cd /d C:\Natural-Gas-Workbench
   set "NGW_ACCEPT_DB=%TEMP%\ngw-provider-%RANDOM%.sqlite"
   py -3 app.py --db "%NGW_ACCEPT_DB%" --port 8503
   ```

2. Run the uninterrupted window, then the separate reconnect/Stop run. Record any late start, gap, staleness, missing pong, or warm-up reset rather than moving the observation window. After each terminal outcome use **Open Saved Audit** and **Export Verified Audit**. Keep the JSON exports and isolated database locally. Reopen the audit with the feed stopped and record the successful verification. Do not capture handshake URLs or credential fields.
3. For connectivity, confirm exact master resolution, socket open and subscription sent, a matching ticker, packet types, first/last trade and receipt timestamps, heartbeat samples, and 30 consecutive completed observed minutes inside the planned window. Treat a missed window as insufficient evidence. For any natural fill, match the saved signal, observed ticker timestamps and price, fees and slippage to the ledger. A buy must use a distinct fresh observation after the signal within the allowed minute and before cutoff. An observed exit must meet the cutoff rules. If there is no natural signal or fill, leave **Genuine fill timing** at **INSUFFICIENT DATA**.

| Pending genuine evidence | Local record |
|---|---|
| Uninterrupted run ID and exported audit digest | Pending |
| Auth/subscription, packet types, first/last trade and receipt, heartbeat, completed bars and gaps | Pending |
| Signals, fills or their absence, observed-price/cost reconciliation | Pending |
| Separate reconnect run ID, Stop outcome and offline audit reopen | Pending |

Paper-only engineering acceptance does not establish strategy approval, executable prices, or live-trading readiness.
