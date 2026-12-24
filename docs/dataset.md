# Synthetic replay source

Use [stephenhib/synthetic-payment-transactions](https://huggingface.co/datasets/stephenhib/synthetic-payment-transactions) on Hugging Face. The [dataset card](https://huggingface.co/datasets/stephenhib/synthetic-payment-transactions/blob/0632c16cc1e0c9c7d549347bf8bcfdc5c52c52a3/README.md) lists MIT and 4,795 test examples. The [row viewer](https://huggingface.co/datasets/stephenhib/synthetic-payment-transactions/viewer/default/test) exposes transaction descriptions and approvals. No dataset files are included.

## Reproducible selection

1. Pin revision `0632c16cc1e0c9c7d549347bf8bcfdc5c52c52a3` and file `data/test-00000-of-00001.parquet`. Keep the download outside Git. Record its checksum and the attribution with each run.
2. Read only `txn_text` and `is_approved` in file order. Take the first 100 valid records. Record skipped row indices and reasons. Fail if fewer than 100 qualify.
3. Build a stable ID from run ID and original row index. Persist the run start and generated change images for retries. Start a new run with a fresh ID when measuring new latency.
4. Simulate updates and deletions explicitly. The dataset supplies transactions, not a database change log.

| Source | Mapping | Guardrail |
| --- | --- | --- |
| Amount token in txn_text, e.g. `$:144.28` | Decimal conversion to 14,428 cents | Reject missing, ambiguous, nonpositive or out-of-range values. Never use floating-point money. |
| is_approved | True becomes SETTLED, false becomes DECLINED | Settlement is a demo assumption. Reject nulls. |
| Replay clock | UTC eventTime at emission | Preserve timestamps on retries. Keep historical dates out of the live freshness metric. |
| Demo defaults | USD and UPSERT | Document the currency assumption. Ignore fraud labels and all card and history fields. |

## Acceptance fixture

Start with one settled payment for 14,428 cents. Change it to declined, then delete it. Redeliver the first image. Expect settlement totals of 14,428, zero, zero and zero when this is the only payment. Keep a small hand-authored equivalent for offline tests. Do not commit the original rows or log raw transaction text.
