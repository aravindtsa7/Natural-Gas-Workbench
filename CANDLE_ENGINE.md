# Live paper candle engine

Live-Data Paper freezes its strategy candle source separately from its live execution transport. **Observed trade samples** remains the default and supplies modeled paper entries from live trade observations. **Dhan historical 1-minute (shadow only)** evaluates the existing strategies and records potential signals for comparison. The signal evaluation never creates a historical-source paper fill.

## Historical snapshots and revisions

- A first-visible historical row enters the ledger as provisional when an exact-contract request begins at or after its IST minute close. An open row or a request started before close provides no confirmation. The parser verifies the requested contract where Dhan echoes identity, the session date, minute grid, ordering, OHLCV and response shape. Identical rows within a response are deduplicated, and conflicting duplicate rows fail validation.
- A second consistent post-close response can stabilize a version for shadow research. Its request must follow the earlier response, and the strategy inputs must agree. Both responses and the decision must fit within the configured observation window, capped at five seconds after the candle closes. The run and its audit display the effective deadline. This cap leaves the live trade and cutoff windows unchanged. A late stabilization may seed later strategy context. A failed poll breaks an unfinished confirmation sequence. Repeated readings establish observed consistency under this policy. Dhan does not expose an exchange finality marker on the sampled endpoint.
- An OHLC change, loss or restoration of a previously visible row, or change in traded-minute eligibility starts a revised provisional version. A missing row or a row with zero volume or a nonpositive price breaks the consecutive traded sequence. A volume-only change is non-material when OHLC and traded eligibility agree, because the supported strategies consume only OHLC. It leaves a valid confirmation sequence intact and is still recorded in the audit.
- A material change to a pending signal's input candles cancels that signal. The shadow analysis can recalculate using the updated stabilized sequence before the same deadline. Each distinct input sequence is evaluated once in its original window. An affected existing fill keeps its original timestamps, prices and audit. Its inputs are flagged, new entries stay blocked and live cutoff handling continues.
- The historical poller uses one second between iterations, the shared chart request pacer, and provider cooldowns. A valid empty same-day response can trigger a paced date-only fallback that excludes next-day spillover. Existing saved charts retain their same-day path. [Dhan Data and Quote API limits](https://github.com/dhan-oss/dhanhq-skills/blob/main/skills/dhanhq/references/error-codes.md)

## December 18 AWS evidence

The Phase 1C.5A audit polled Dhan for NATGASMINI 360 CE (586757) across 30 minute closes from 23:25 to 23:54 IST. All 30 rows appeared while their minutes were open. The 23:39 candle first appeared after close at **0.476 s** with volume **86**. At **1.528 s**, Dhan showed volume **88** with identical OHLC. The regression fixture copies the poll records around that change. The new ledger records a non-material volume revision and stabilizes the unchanged strategy inputs at the second read. [Audited Dhan revision fixture](fixtures/dhan_20261218_volume_revision.json)

| Replay policy on the same 30 AWS minutes | Median after close | p95 after close | Maximum after close | Within five seconds |
|---|---:|---:|---:|---:|
| First post-close row | 0.596 s | 1.054 s | 1.057 s | 30/30 |
| Two consistent OHLC and eligibility observations | 1.651 s | 2.105 s | 2.114 s | 30/30 |
| Two identical OHLCV observations | 1.682 s | 2.114 s | 2.579 s | 30/30 |

The replay uses AWS receipt and validation times and nearest-rank p95. The selected heuristic left as little as 2.886 seconds in the original window. This late-session sample measures one contract and one polling cadence. It provides no exchange finality guarantee or proof that a subsequent eligible live trade will arrive before the deadline. Historical evaluation stays in shadow mode.

## Stop, diagnostics and position risk

Stop latches cancellation for the run, clears pending work and discards late historical results. Token acquisition checks cancellation before initial and retry auth, while waiting for the shared lock, and at issuance admission after request preparation. Once an issuance is admitted, the shared lock and atomic cache replacement stay in force through completion. A stopped caller cannot use the result. Active consumers can reuse a valid replacement, and a failed admitted issuance retains the normal cooldown.

Opt-in WebSocket diagnostics track execution outcomes, receipt freshness, and the freshness of duplicate receipts separately. A stale duplicate cannot update the last accepted trade or the watchdog. Heartbeats remain transport evidence. The existing trade age, entry and cutoff windows, and session loss gate continue to apply to observed paper execution. A position without an eligible observed cutoff exit stays unresolved. Intrabar stop-loss and take-profit require a separate specification.
