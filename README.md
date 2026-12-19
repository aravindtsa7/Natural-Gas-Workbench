# Natural Gas Workbench

A local Windows workbench for saved MCX data and paper-only research. Research Validation for the Dec 10–11, 2026 engineering sessions is **INSUFFICIENT DATA**.

## Windows quick start

1. Install Python 3.12 or later, then run `py -3 -m venv .venv` and `.\.venv\Scripts\python.exe -m pip install -r requirements.txt` in PowerShell. Double-click **Open-Natural-Gas.bat**. Keep its console open and open `http://127.0.0.1:8502` in Chrome if needed. The launcher uses `research-demo.sqlite` in the Workbench folder.
2. In **Data Library**, filter the expiry, strike, side and security ID. **Open Chart** uses the exact saved session offline, including after expiry. The first and last candle and internal gaps describe observed coverage. Raw volume remains unit unverified. Use **Check Eligibility** with your cutoff and research settings before a backtest.
3. In **Multi-session Research**, choose a contract, dates, cutoff and costs to run the baseline. In **Strategy Lab & Compare**, choose versioned strategies on one common eligible set of dates. Reopen a saved report from its dropdown to verify its hashes and ledger.
4. In **Research Validation**, preview development only, declare previously seen dates, and freeze the plan with a later, disjoint holdout and explicit minimums and thresholds. Evaluate the frozen holdout, then use **Reopen Report** to verify the verdict. Dec 10–11 are already-seen engineering dates.
5. In **Offline Paper Replay**, choose an exact saved session, strategy, cutoff, costs and positive loss limit. **Start Replay** freezes the setup and pauses before the first open. **Step One Event** advances an open or a candle completion. Use **Resume**, **Pause**, or **Stop Replay**. **Open and Verify** checks the saved event journal and ledger offline.

The demo remains under **Demo Strategy Lab** and **Paper Bot**. **MCX Daily CSV** accepts a Date Wise CSV from the official exchange. [MCX Bhavcopy](https://www.mcxindia.com/market-data/bhavcopy?slinkpage=y)

## Live-Data Paper

Live Data and unsaved Dhan charts use backend credentials and require a Dhan Data API entitlement. Copy `.env.example` to `.env` and configure the backend before using those features. The Dhan views show a masked authentication status, and Live-Data Paper also shows the active feed state. Saved charts and offline research work without Dhan credentials. See [Dhan configuration and Ubuntu AWS deployment](DEPLOYMENT.md).

**PAPER ONLY / UNVALIDATED STRATEGY** remains visible throughout the run. Enter the exact active option, explicit IST session bounds and cutoff, strategy, costs, risk and observation settings. Select the strategy candle source independently of the live execution transport. Confirm and select **Start Live Paper**.

**Observed trade samples** retains the sampled-candle warm-up and continuity rules. **Dhan historical 1-minute (shadow only)** evaluates consecutive historical traded candles after two consistent post-close reads. Shadow signals use the original next-minute deadline and create no modeled orders or fills. In observed mode, a modeled buy requires a distinct eligible live trade with both trade and receipt times after the decision. Enable candle diagnostics to see sampled coverage, freshness on duplicate receipts, and historical observation timing. See [the candle engine policy and evidence](CANDLE_ENGINE.md).

**Stop Live Paper** cancels pending work and prevents the stopped run from using later provider responses. An already admitted token issuance can finish publishing to the shared cache. A position without a defensible observed exit remains unresolved. The session loss gate checks projected costs at entry and realized net at cutoff. Intrabar stop-loss and take-profit are a separate requirement. Use **Open Saved Audit** and **Export Verified Audit** after Stop or cutoff for a credential-free local record. Use **Test Feed Reconnect** only in a separate session from the uninterrupted acceptance window.

The [paper-only acceptance report](PAPER_ACCEPTANCE.md) contains the isolated Windows launch command, predeclared provider window and remaining checklist. [DhanHQ feed reference](https://github.com/dhan-oss/dhanhq-skills/blob/main/skills/dhanhq/references/live-feed.md) · [Data API entitlement](https://dhan.co/support/platforms/dhanhq-api/is-a-data-api-subscription-required/)

## Regression tests

Run `.\.venv\Scripts\python.exe -m unittest discover -v` on Windows or `.venv/bin/python -m unittest discover -v` on Ubuntu. Install Node for the browser-like tests and `dhanhq==2.3.0` for the optional SDK control tests. The optional Dec 10 exchange CSV test uses `MCX_PUBLIC_CSV` if set to the local fixture path. Dhan authentication tests use synthetic credentials and mocked transports.
