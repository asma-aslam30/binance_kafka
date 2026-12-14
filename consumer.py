import json, time
import psycopg2
from psycopg2.extras import execute_values
from kafka import KafkaConsumer
from db_config import DB, BROKER, TOPIC

BATCH_SIZE = 50
FLUSH_SECONDS = 10

INSERT_SQL = """
INSERT INTO crypto_prices (symbol, price, event_ts, kafka_partition, kafka_offset)
VALUES %s
ON CONFLICT (kafka_partition, kafka_offset) DO NOTHING
"""

def connect_db(retries=6, wait=10):
    for attempt in range(1, retries + 1):
        try:
            return psycopg2.connect(**DB)
        except psycopg2.OperationalError as e:
            print('DB not ready', attempt, '/', retries, ':', e)
            time.sleep(wait)
    raise RuntimeError('Could not connect to the database')

conn = connect_db()
cur = conn.cursor()

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=[BROKER],
    group_id='crypto-loader',
    auto_offset_reset='earliest',
    enable_auto_commit=False,
    value_deserializer=lambda x: json.loads(x.decode('utf-8')),
)

batch, last_flush = [], time.time()

def flush():
    global batch, last_flush, conn, cur
    if not batch:
        last_flush = time.time()
        return
    try:
        execute_values(cur, INSERT_SQL, batch)
        conn.commit()
        consumer.commit()          # Kafka offset sirf DB commit ke baad
        print('loaded', len(batch), 'rows; my partitions:',
              sorted(p.partition for p in consumer.assignment()))
        batch = []
    except psycopg2.Error as e:
        print('DB insert failed, will retry:', type(e).__name__, e)
        try:
            conn.rollback()
        except Exception:
            pass
        if conn.closed:
            conn = connect_db()
            cur = conn.cursor()
    last_flush = time.time()

print('Consumer started. Waiting for messages...')
while True:
    records = consumer.poll(timeout_ms=1000)
    for msgs in records.values():
        for m in msgs:
            v = m.value
            batch.append((v['symbol'], v['price'], v['ts'], m.partition, m.offset))
    if batch and (len(batch) >= BATCH_SIZE or time.time() - last_flush >= FLUSH_SECONDS):
        flush()