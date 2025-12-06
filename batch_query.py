'''
import mysql.connector

conn = mysql.connector.connect(host="localhost", user="root", password="root", database="stockdata")
cur = conn.cursor()

cur.execute("""
    SELECT symbol, COUNT(*), AVG(close), MAX(close), MIN(close)
    FROM stock_prices
    GROUP BY symbol
""")

print("\n--- Batch Mode Results ---")
for row in cur.fetchall():
    print(f"Symbol: {row[0]}, Count: {row[1]}, Avg: {row[2]}, Max: {row[3]}, Min: {row[4]}")

conn.close()
'''
import mysql.connector 
import matplotlib.pyplot as plt 
import pandas as pd

#Connect to MySQL
conn = mysql.connector.connect( host="localhost", user="root",  password="root", database="stockdata" ) 
cur = conn.cursor()

#Query batch mode stats from stock_prices
cur.execute(""" SELECT symbol, COUNT(*), AVG(close), MAX(close), MIN(close) FROM stock_prices GROUP BY symbol """)

batch_data = cur.fetchall() 
batch_df = pd.DataFrame(batch_data, columns=["symbol", "count", "avg", "max", "min"]) 
print("\n--- Batch Mode Results ---") 
print(batch_df)

#Query most recent streaming aggregates from aggregates table
cur.execute(""" SELECT symbol, AVG(avg_price), MAX(max_price), MIN(min_price) FROM aggregates GROUP BY symbol """)

stream_data = cur.fetchall() 
stream_df = pd.DataFrame(stream_data, columns=["symbol", "avg", "max", "min"]) 
print("\n--- Streaming Mode Results (Aggregates Table) ---") 
print(stream_df)

conn.close()

#Merge for comparison
merged = pd.merge(batch_df, stream_df, on="symbol", suffixes=("_batch", "_stream"))

#Plot
symbols = merged["symbol"] 
x = range(len(symbols))

plt.figure(figsize=(12, 6))

plt.subplot(1, 3, 1) 
plt.bar(x, merged["avg_batch"], width=0.4, label="Batch", align="edge") 
plt.bar(x, merged["avg_stream"], width=-0.4, label="Stream", align="edge") 
plt.xticks(x, symbols) 
plt.title("Avg Close Price") 
plt.legend()

plt.subplot(1, 3, 2) 
plt.bar(x, merged["max_batch"], width=0.4, label="Batch", align="edge") 
plt.bar(x, merged["max_stream"], width=-0.4, label="Stream", align="edge") 
plt.xticks(x, symbols) 
plt.title("Max Close Price") 
plt.legend()

plt.subplot(1, 3, 3) 
plt.bar(x, merged["min_batch"], width=0.4, label="Batch", align="edge") 
plt.bar(x, merged["min_stream"], width=-0.4, label="Stream", align="edge") 
plt.xticks(x, symbols) 
plt.title("Min Close Price") 
plt.legend()

plt.suptitle(" Batch vs Streaming Aggregates Comparison") 
plt.tight_layout() 
plt.show()


