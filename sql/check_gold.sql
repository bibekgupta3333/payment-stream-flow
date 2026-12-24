-- Use the same summary in Spark and Trino after publishing gold.
SELECT status, count(*) AS payments, sum(settlement_cents) AS settled_cents
FROM lake.payments.gold
GROUP BY status
ORDER BY status;
