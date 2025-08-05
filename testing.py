from ta.momentum import RSIIndicator
import pandas as pd
import ccxt

exchange = ccxt.bybit()
symbol = 'GRASS/USDT'
timeframe = '1m'

ohlcv = exchange.fetch_ohlcv(symbol, timeframe=timeframe, limit=200)
df = pd.DataFrame(ohlcv, columns=['timestamp', 'open', 'high', 'low', 'close', 'volume'])

rsi = RSIIndicator(df['close'], window=14).rsi()

print("Last closed candle time (UTC):", pd.to_datetime(df['timestamp'].iloc[-2], unit='ms'))
print("RSI (ta lib) at that time:", rsi.iloc[-2])
print("Current candle time (UTC):", pd.to_datetime(df['timestamp'].iloc[-1], unit='ms'))
print("RSI (ta lib) at that time:", rsi.iloc[-1])
