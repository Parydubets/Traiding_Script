import ccxt
import pandas as pd
import asyncio
import aiofiles
from datetime import datetime, timedelta
from ta.momentum import RSIIndicator
from math import ceil
import socket
import json
import threading

HOST = '127.0.0.1'
PORT = 65432

# === Завантаження сигналів ===
df = pd.read_csv('setups.csv', encoding='cp1251', sep=';')

# === CCXT і біржа ===
exchange = ccxt.bybit({
    'enableRateLimit': True,
})

# === Параметри ===
TF = '15m'
LIMIT = 200

# === Функція для отримання історичних OHLCV ===
async def fetch_ohlcv(symbol, since_ts):
    since = int(since_ts.timestamp() * 1000)
    ohlcv = exchange.fetch_ohlcv(symbol, timeframe=TF, since=since, limit=LIMIT)
    print(f"📦 Отримано {len(ohlcv)} рядків OHLCV для {symbol}")
    df = pd.DataFrame(ohlcv, columns=["timestamp", "open", "high", "low", "close", "volume"])
    df["datetime"] = pd.to_datetime(df["timestamp"], unit="ms") + timedelta(hours=3)
    return df

async def wait_until_next_15min():
    now = datetime.now()
    seconds_to_next = (15 - now.minute % 15) * 60 - now.second
    wait_time = seconds_to_next + 15
    print(f"⏳ Чекаємо {wait_time} секунд до наступної 15-хвилинки (з затримкою)...")
    await asyncio.sleep(wait_time)

async def process_signal(idx, row):
    symbol = row['Pair'].replace("USDT", "/USDT")
    direction = row['Direction']
    comment = row['Comment']
    raw_time = datetime.strptime(row['Time'], "%d.%m.%Y %H:%M")
    signal_time = raw_time

    minute_block = ceil(raw_time.minute / 15) * 15
    aligned_time = raw_time.replace(minute=0, second=0, microsecond=0) + timedelta(minutes=minute_block)
    timestamp = aligned_time

    print(f"[{idx}] ⭮️ Обробка сигналу: {symbol} ({direction}) з {signal_time}")

    preload_ts = timestamp - timedelta(minutes=50 * 15)
    df_price = await fetch_ohlcv(symbol, preload_ts)

    while True:
        try:
            rsi = RSIIndicator(close=df_price["close"]).rsi()
            sma_rsi = rsi.rolling(window=14).mean()
            df_price["rsi"] = rsi
            df_price["sma_rsi"] = sma_rsi

            signal_index = df_price[df_price["datetime"] < timestamp].index.max()

            if pd.isna(signal_index) or signal_index < 1:
                print(f"[{idx}] ⏳ {datetime.now()} Ще немає свічок після {timestamp} — чекаю...")
                await wait_until_next_15min()
                df_price = await fetch_ohlcv(symbol, preload_ts)
                continue

            signal_row = df_price.iloc[(df_price["datetime"] - signal_time).abs().argsort()[:1]]
            signal_price = signal_row["close"].values[0]

            for i in range(signal_index, len(df_price)):
                t = df_price["datetime"].iloc[i]
                curr_rsi = df_price["rsi"].iloc[i]
                curr_sma = df_price["sma_rsi"].iloc[i]
                prev_rsi = df_price["rsi"].iloc[i - 1]
                prev_sma = df_price["sma_rsi"].iloc[i - 1]

                print(f"[{idx}] ⏱️ {t} — RSI={curr_rsi:.2f}, SMA(RSI)={curr_sma:.2f}")

                if direction == 'Long' and prev_rsi > prev_sma and curr_rsi < curr_sma:
                    await log_result(idx, row['Pair'], row['Exchange'], direction, comment, curr_rsi, curr_sma, signal_time, signal_price, t, df_price["close"].iloc[i], ((df_price["close"].iloc[i] - signal_price) / signal_price) * 100)
                    return
                if direction == 'Long' and curr_rsi > 70:
                    await log_result(idx, row['Pair'], row['Exchange'], direction, comment, curr_rsi, curr_sma, signal_time, signal_price, t, df_price["close"].iloc[i], ((df_price["close"].iloc[i] - signal_price) / signal_price) * 100)
                    return
                if direction == 'Short' and prev_rsi < prev_sma and curr_rsi > curr_sma:
                    await log_result(idx, row['Pair'], row['Exchange'], direction, comment, curr_rsi, curr_sma, signal_time, signal_price, t, df_price["close"].iloc[i], ((signal_price - df_price["close"].iloc[i]) / signal_price) * 100)
                    return
                if direction == 'Short' and curr_rsi < 30:
                    await log_result(idx, row['Pair'], row['Exchange'], direction, comment, curr_rsi, curr_sma, signal_time, signal_price, t, df_price["close"].iloc[i], ((signal_price - df_price["close"].iloc[i]) / signal_price) * 100)
                    return

            print(f"[{idx}] 🔁 Ще не виконано умову — чекаю нові свічки...")
            await wait_until_next_15min()
            df_new = await fetch_ohlcv(symbol, df_price["datetime"].iloc[-50])
            df_price = pd.concat([df_price, df_new]).drop_duplicates(subset="timestamp").reset_index(drop=True)

        except Exception as e:
            print(f"[{idx}] ❌ Помилка обробки {symbol}: {e}")
            await asyncio.sleep(60)

async def log_result(idx, pair, exchange, direction, comment, rsi, ema, signal_time, signal_price, cross_time, cross_price, delta):
    async with aiofiles.open("analyzer2.csv", mode="a", encoding='cp1251') as f:
        await f.write(f"{idx};{pair};{exchange};{direction};"
                      f"{comment};"
                      f"{rsi:.2f};{ema:.2f};"
                      f"{signal_time:%d.%m.%Y %H:%M};"
                      f"{signal_price:.4f};"
                      f"{cross_time:%d.%m.%Y %H:%M};"
                      f"{cross_price:.4f};"
                      f"{delta:.3f}\n")
    print(f"[{idx}] 📊 {pair} {direction} Signal: {signal_time:%H:%M}, {signal_price:.4f} → Cross: {cross_time:%H:%M}, {cross_price:.4f}, Δ: {delta:.4f}%")

def handle_connection(conn, addr, idx):
    with conn:
        try:
            data = conn.recv(1024)
            if data:
                signal = json.loads(data.decode('utf-8'))
                asyncio.run(process_signal(idx, signal))
        except Exception as e:
            print(f"[WS {idx}] ❌ Помилка з'єднання: {e}")

def listen_websocket():
    print("🔌 Підключення до WebSocket...")
    idx = 1000
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind((HOST, PORT))
        s.listen()
        print(f"🩲 Очікування сигналів на {HOST}:{PORT}")
        while True:
            conn, addr = s.accept()
            print(f"📢 Нове з'єднання від {addr}")
            threading.Thread(target=handle_connection, args=(conn, addr, idx)).start()
            idx += 1

async def delayed_process(idx, row, delay_seconds):
    await asyncio.sleep(delay_seconds)
    await process_signal(idx, row)

async def main():
    async with aiofiles.open("analyzer.csv", mode="w", encoding="utf-8") as f:
        await f.write("SignalID;Pair;Exchange;Direction;Comment;RSI;EMA;SignalTime;SignalPrice;CrossTime;CrossPrice;Delta%\n")

    tasks = [asyncio.create_task(delayed_process(idx, row, idx)) for idx, row in df.iterrows()]
    await asyncio.gather(*tasks)

async def menu():
    print("Виберіть режим:")
    print("1 - Аналіз сигналів з файлу")
    print("2 - Прослуховування WebSocket")
    while True:
        choice = input("➡️ Введіть 1 або 2: ").strip()
        if choice == '1':
            await main()
            break
        elif choice == '2':
            listen_websocket()
            break
        else:
            print("❌ Невірний вибір. Спробуйте ще.")

if __name__ == "__main__":
    asyncio.run(menu())