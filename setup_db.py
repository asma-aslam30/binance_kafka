import psycopg2
from db_config import DB

conn = psycopg2.connect(**DB)
cur = conn.cursor()
cur.execute("SELECT version()")
print("Connected:", cur.fetchone()[0])

cur.execute("""
CREATE TABLE IF NOT EXISTS crypto_prices (
  symbol          VARCHAR(20)   NOT NULL,
  price           NUMERIC(18,8) NOT NULL,
  event_ts        TIMESTAMP     NOT NULL,
  kafka_partition INT           NOT NULL,
  kafka_offset    BIGINT        NOT NULL,
  PRIMARY KEY (kafka_partition, kafka_offset)
)""")
cur.execute("""
CREATE INDEX IF NOT EXISTS idx_prices_symbol_ts
  ON crypto_prices (symbol, event_ts DESC)""")
conn.commit()

cur.execute("SELECT COUNT(*) FROM crypto_prices")
print("Rows in table:", cur.fetchone()[0])
conn.close()