DB = dict(
    host="crypto-db.crs4awqga3a8.us-west-2.rds.amazonaws.com",          # RDS console se copy kiya hua endpoint
    port=5432,
    dbname='crypto',
    user='postgres',
    password='postgres123',
    sslmode='require',
    connect_timeout=15,
)
BROKER = '52.42.35.108:9092'      # VM ki public IP, stop/start ke baad badal jati hai
TOPIC = 'crypto_prices'