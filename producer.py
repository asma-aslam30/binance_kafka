import json, time, requests
from kafka import KafkaProducer

BROKER = '52.42.35.108:9092'      # your VM's public IP; changes after a stop/start
TOPIC = 'crypto_prices'
SYMBOLS = ['BTCUSDT', 'ETHUSDT', 'SOLUSDT', 'BNBUSDT']
URL = 'https://api.binance.com/api/v3/ticker/price'

producer = KafkaProducer(
    bootstrap_servers=[BROKER],
    key_serializer=lambda k: k.encode('utf-8'),
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
)

while True:
    try:
        resp = requests.get(
            URL,
            params={'symbols': json.dumps(SYMBOLS, separators=(',', ':'))},
            timeout=5,
        )
        resp.raise_for_status()
        now = time.strftime('%Y-%m-%d %H:%M:%S', time.gmtime())
        for item in resp.json():
            event = {'symbol': item['symbol'], 'price': float(item['price']), 'ts': now}
            meta = producer.send(TOPIC, key=item['symbol'], value=event).get(timeout=10)
            print(item['symbol'], item['price'], '-> partition', meta.partition, 'offset', meta.offset)
    except requests.RequestException as e:
        print('Binance request failed, retrying:', e)
    time.sleep(2)