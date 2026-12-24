# Operator console wireframe

Python FastAPI renders a single HTML page with two independent readings. The first answers “How long did changes take to reach gold?” The second answers “What did the producer receive?” A new payment may appear in the log while gold is unchanged. All values in these sketches are illustrative.

## Desktop

```text
Paymnet Stream Flow                   Local demo        [Refresh]

GOLD PUBLICATION                                 [Open in Grafana]
18m 42s   p95     Within target           Last push 14:08:02 UTC
0m [===============|.................................] 60m target
    Event time to publication                  Target under 1 hour

- - - - - - - - - - - - - - tear here - - - - - - - - - - - - -

PRODUCER RECEIPTS                          [Send demo payment]
[All] [Settled] [Declined]               2 events · newest first
Event time (UTC)      Payment ID     Change    Outcome      USD
2026-12-23 14:10:02   pay-401        UPSERT    Settled     12.34
2026-12-23 14:09:18   pay-400        UPSERT    Declined     8.50
```

Use a dark pine band with a lime ruler above an ivory receipt. The perforated divider is decorative. Omit the sketch's “tear here” text. Align monetary values on the decimal point with tabular numerals. Reserve amber for warnings, and always print the status in words.

## Mobile

```text
Paymnet Stream Flow      [Refresh]
Local demo

GOLD PUBLICATION
18m 42s p95          Within target
[=========|.................] 60m
Last push 14:08:02 UTC
[Open in Grafana]
- - - - - - - - - - - - - - - -
PRODUCER RECEIPTS
[       Send demo payment       ]
[All] [Settled] [Declined]
2026-12-23 14:10:02 UTC
pay-401                     UPSERT
Settled                 USD 12.34
```

Stack each receipt below 640 px. Wrap long IDs without truncation. Keep field names available to screen readers and preserve the desktop reading order.

## Data and interactions

- Read `payment_gold_freshness_seconds` and its last successful push time through the server. Label the measurement window used by the publisher. Compare raw seconds against 3,600 before formatting. At or above 3,600 show **Over target** and retain the full value beyond the ruler.
- If monitoring is unconfigured, show **Gold monitoring unavailable**. A missing sample shows **No publication yet**. When the push exceeds the configured age limit, show **Stale** with the last timestamp and suppress the passing verdict. Link to Grafana only when configured.
- Refresh and outcome filters use GET. Preserve selection in the URL. Filters affect only the receipts. A filtered empty list offers **Show all**. A producer outage keeps gold visible with a separate retry action.
- Demo submission uses POST followed by a redirect to prevent browser reload from resending. Show the returned ID and producer acknowledgement. Never imply successful gold publication. On a timeout, ask the operator to check the log before retrying.

## Acceptance checks

- With scripting disabled, keyboard users can refresh, filter and send a demo payment. Preserve visible focus, expose selected filters and announce submission results.
- At 320 px width and 200% zoom, controls wrap, IDs remain readable and no horizontal page scrolling is required. Aim for 44 px touch targets and at least 4.5:1 body text contrast.
- Check 3,599 and 3,600 seconds, stale metrics, both sources unavailable independently, an empty stream and a declined payment. Sending a demo event alone must never move the gold ruler.
