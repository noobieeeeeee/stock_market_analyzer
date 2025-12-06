import requests, time, json
from kafka import KafkaProducer

#API_KEY = 'CKHROM12FMSBJMGF'
#API_KEY='R6697CH1V6035V09'
API_KEY='NW1F1V0TI6WTO5GD'
SYMBOL = 'AAPL'
TOPIC = 'stockdata'
producer = KafkaProducer(bootstrap_servers='localhost:9092', value_serializer=lambda v: json.dumps(v).encode('utf-8'))

def fetch_data():
    url = f"https://www.alphavantage.co/query?function=TIME_SERIES_INTRADAY&symbol={SYMBOL}&interval=1min&apikey={API_KEY}"
    r = requests.get(url).json()
    print("requesting:",url)
    print(r)
    return r.get("Time Series (1min)", {})

while True:
    stock_data = fetch_data()
    print(stock_data)
    for ts, vals in stock_data.items():
        record = {
            "timestamp": ts, "symbol": SYMBOL,
            "open": vals["1. open"], "high": vals["2. high"],
            "low": vals["3. low"], "close": vals["4. close"],
            "volume": vals["5. volume"]
        }
        producer.send(TOPIC, value=record)
    print("Published to Kafka.")
    time.sleep(60)

