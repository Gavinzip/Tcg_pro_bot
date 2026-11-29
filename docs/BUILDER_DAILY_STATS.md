# Builder daily draw report

Read-only GET `/v1/leaderboards/:eventId/builder-daily-stats`.

This route is disabled without `EVENT_BUILDER_STATS_REPORT_TOKEN`. It uses a dedicated bearer credential and does not authorize that credential for profile or existing evidence routes. Configure only after the PR is merged; GitHub deploys main. Use a new report-only secret; do not reuse a Partner or website credential for this report.

Required query: `builder` (bytes32) and timezone-qualified `activity_start_at`. Optional `activity_end_at` is exclusive. No other query keys or repeated keys are accepted. Event scope is `EVENT_BUILDER_STATS_EVENT_ID` (default `bnb-renaiss-2026`), and the requested builder must equal the indexed event definition. `EVENT_LEADERBOARD_API_ENABLED=1` is also required.

The SQLite database is opened mode=ro/query_only. A single read transaction pins the current event revision, latest complete snapshot, insertion watermark, confirmed block/time bounds and health. Daily rows use Asia/Taipei, sum confirmed paid checkout draw_count (not transaction counts), retain unknown pack IDs and return no personal records. Frozen finite evidence is supported. Missing/incompatible evidence and unsafe integers fail explicitly; no zero or partial response substitutes for a failed read.

Returns sourceStartAt/activityStartAt/activityEndAt, dataThroughAt/generatedAt, snapshotId/throughBlock, sourceWarning, totals and daily per-pack rows. `sourceDraws` covers available indexed history; it does not claim chain lifetime history. `activityDraws` applies the supplied activity range. Transactions can include multiple draws. At most two concurrent aggregate reads and 30 authenticated reads/minute, with HTTP 429/Retry-After. HTTP responses are no-store.

The private Sites backend calls the Partner leaderboard to obtain current activity dates and its total, then calls this report route. It caches the last complete successful response in D1 for 60 seconds, labels retained data on failures, and keeps all credentials server-side. No counting rules or existing leaderboard routes change.

## Paid volume

Daily rows and totals also return `sourcePaidAmountRaw` and `activityPaidAmountRaw` as exact decimal integer strings. These sum the confirmed ledger's `paid_amount_raw`, retaining the same snapshot, builder and time boundaries as draw counts. The audited BSC source accepts USDT checkout payments only; report metadata declares `currency: USDT`, `tokenDecimals: 18`, and rejects incompatible configured units. Amounts do not include native gas costs. Missing/malformed payment evidence fails rather than producing a guessed zero. Do not multiply current catalogue prices over historical draws: actual payments preserve discounts and historical prices.
