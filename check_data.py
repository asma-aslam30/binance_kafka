import psycopg2
from db_config import DB

conn = psycopg2.connect(**DB)
cur = conn.cursor()

def show(title, sql):
    print("\n==", title)
    cur.execute(sql)
    cols = [d[0] for d in cur.description]
    print(" | ".join(cols))
    for row in cur.fetchall():
        print(" | ".join(str(x) for x in row))

show("Total rows", "SELECT COUNT(*) AS total FROM crypto_prices")
show("Rows per partition",
     "SELECT kafka_partition, COUNT(*) AS rows_loaded FROM crypto_prices GROUP BY 1 ORDER BY 1")
show("Latest price per coin", """
SELECT symbol, price, event_ts FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY event_ts DESC) AS rn
  FROM crypto_prices) t WHERE rn = 1""")
show("Last 5 minutes, per minute", """
SELECT symbol, DATE_TRUNC('minute', event_ts) AS minute,
       MIN(price) AS low, MAX(price) AS high, ROUND(AVG(price),2) AS avg_price, COUNT(*) AS ticks
FROM crypto_prices
WHERE event_ts > (NOW() AT TIME ZONE 'UTC') - INTERVAL '5 minutes'
GROUP BY 1, 2 ORDER BY 2 DESC, 1""")
conn.close()