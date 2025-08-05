import ccxt
import pandas as pd
import time
import csv
from datetime import datetime, timedelta
import socket
import json
from ta.momentum import RSIIndicator
from ta.trend import SMAIndicator

HOST = '127.0.0.1'
PORT = 65432

symbol = "GRASS/USDT"
exchange_name = "BYBIT"
interval = '1m'
slow_period = 14
upper_third = 60
lower_third = 40
oversold = 30
overbought = 70

recent_signals = {}

print(f"📡 Старт збору RSI для {symbol} ({exchange_name})")

MAX_HISTORY = 200


def is_recent_duplicate(direction, comment, timestamp, delta_minutes=5):
    key = (direction, comment)
    last_time = recent_signals.get(key)
    if last_time and (timestamp - last_time).total_seconds() < delta_minutes * 60:
        return True
    return False


def wait_until_next_minute_with_offset(offset=15):
    now = datetime.now()
    seconds = now.second
    delay = (60 - seconds + offset) % 60
    time.sleep(delay)


def get_current_rsi_15m():
    try:
        exchange = ccxt.bybit()
        ohlcv = exchange.fetch_ohlcv(symbol, timeframe='15m', limit=slow_period + 2)
        df = pd.DataFrame(ohlcv, columns=["timestamp", "open", "high", "low", "close", "volume"])
        df["rsi"] = RSIIndicator(close=df["close"], window=slow_period).rsi()
        return df["rsi"].iloc[-2]
    except Exception as e:
        print("❌ get_current_rsi_15m помилка:", e)
        return None


def write(data):
    with open('setups.csv', 'a', newline='') as csvfile:
        writer = csv.writer(csvfile, delimiter=';', quotechar='|', quoting=csv.QUOTE_MINIMAL)
        writer.writerow(data)
        send_signal(data)


def send_signal(signal_data):
    try:
        data = {
            'Pair': signal_data[0],
            'Exchange': exchange_name,
            'Timeframe': signal_data[2],
            'Direction': signal_data[3],
            'Comment': signal_data[4],
            'RSI': signal_data[5],
            'SMA': signal_data[6],
            'Time': signal_data[7],
        }
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.connect((HOST, PORT))
            s.sendall(json.dumps(data).encode('utf-8'))
    except Exception as e:
        print("❌ Socket send помилка:", e)


def check_for_setup(df):
    if len(df) < slow_period + 2:
        print("⏳ Недостатньо RSI/SMA даних для перевірки сигналу")
        return False

    # Додаємо SMA по RSI
    rsi_series = RSIIndicator(close=df["close"], window=slow_period).rsi()
    df["rsi"] = rsi_series
    df["sma_rsi"] = SMAIndicator(close=rsi_series, window=slow_period).sma_indicator()

    if len(df) < 3:
        print("⚠️ Недостатньо валідних рядків після dropna()")
        return False

    prev = df.iloc[-3]
    current = df.iloc[-2]  # остання повністю сформована свічка

    prev_rsi = prev["rsi"]
    prev_sma = prev["sma_rsi"]
    curr_rsi = current["rsi"]
    curr_sma = current["sma_rsi"]
    timestamp_dt = current["datetime"]

    setup_data = [
        symbol.replace('/', ''),
        exchange_name,
        interval,
        '', '',  # Direction, Comment
        round(curr_rsi, 2),
        round(curr_sma, 2),
        (timedelta(hours=3) + timestamp_dt).strftime('%d.%m.%Y %H:%M:%S')
    ]

    print(f"[{setup_data[7]}]  → RSI: {curr_rsi:.2f}, SMA: {curr_sma:.2f}, Prev RSI: {prev_rsi:.2f}, Prev SMA: {prev_sma:.2f}")

    cross_up = prev_rsi > prev_sma and curr_rsi < curr_sma
    cross_down = prev_rsi < prev_sma and curr_rsi > curr_sma
    #print("cross_up:",cross_up, "cross_down:", cross_down)

    if cross_up and curr_rsi > upper_third:
        setup_data[3] = 'Short'
        setup_data[4] = 'ПЕРЕТИН_ВЕРХ'
    elif cross_down and curr_rsi < lower_third:
        setup_data[3] = 'Long'
        setup_data[4] = 'ПЕРЕТИН_НИЗ'
    elif prev_rsi < oversold and curr_rsi > prev_rsi:
        setup_data[3] = 'Long'
        setup_data[4] = 'ПЕРЕПРОДАНО'
    elif prev_rsi > overbought and curr_rsi < prev_rsi:
        setup_data[3] = 'Long'
        setup_data[4] = 'ПЕРЕТИН_НИЗ'
    else:
        return False

    if is_recent_duplicate(setup_data[3], setup_data[4], timestamp_dt):
        print("⚠️ Дублікат сигналу — пропущено")
        return False

    write(setup_data)
    recent_signals[(setup_data[3], setup_data[4])] = timestamp_dt
    print(f"📢 Сигнал: {setup_data[3]} — {setup_data[4]} (RSI: {curr_rsi:.2f})")
    return True


# === Main execution ===
try:
    while True:
        wait_until_next_minute_with_offset(offset=15)

        try:
            exchange = ccxt.bybit()
            limit = max(MAX_HISTORY, slow_period * 3)
            ohlcv = exchange.fetch_ohlcv(symbol, timeframe='1m', limit=limit)
            df = pd.DataFrame(ohlcv, columns=["timestamp", "open", "high", "low", "close", "volume"])
            df["datetime"] = pd.to_datetime(df["timestamp"], unit="ms")
            df["rsi"] = RSIIndicator(close=df["close"], window=slow_period).rsi()

            current_rsi_15 = get_current_rsi_15m()
            if current_rsi_15 is not None:
                check_for_setup(df)

        except Exception as e:
            print("❌ Основний цикл помилка:", e)
            time.sleep(60)

except KeyboardInterrupt:
    print("\n⏹️ Збір зупинено вручну.")
