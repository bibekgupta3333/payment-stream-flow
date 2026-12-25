"""Column definitions and SQL validation shared by silver and gold."""

FIELDS = "id STRING, amount_cents BIGINT, currency STRING, status STRING, event_time TIMESTAMP"
VALID = """
    id RLIKE '^[a-zA-Z0-9_-]{1,80}$' AND amount_cents > 0 AND currency = 'USD'
    AND status IN ('SETTLED', 'DECLINED') AND op IN ('UPSERT', 'DELETE')
    AND event_time IS NOT NULL
"""
