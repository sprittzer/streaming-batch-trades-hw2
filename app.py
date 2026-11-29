import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from urllib.parse import urlencode
from urllib.request import urlopen

import psycopg
import websocket
from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic

BOOTSTRAP = os.getenv('KAFKA_BOOTSTRAP', 'localhost:19092')
DATABASE_URL = os.getenv('DATABASE_URL', 'postgresql://trades:trades_demo@localhost:5433/trades')
TOPIC = os.getenv('TOPIC', 'spot-agg-trades')
SYMBOL = os.getenv('SYMBOL', 'ETHUSDT').upper()
REST_URL = os.getenv('BINANCE_REST_URL', 'https://data-api.binance.vision')
WS_URL = os.getenv('BINANCE_WS_URL', 'wss://data-stream.binance.vision')


def ensure_topic():
    admin = AdminClient({'bootstrap.servers': BOOTSTRAP})
    if TOPIC not in admin.list_topics(timeout=10).topics:
        result = admin.create_topics([NewTopic(TOPIC, num_partitions=1, replication_factor=1)])
        try:
            result[TOPIC].result(timeout=10)
        except Exception as exc:
            if 'TOPIC_ALREADY_EXISTS' not in str(exc):
                raise


def producer():
    return Producer({'bootstrap.servers': BOOTSTRAP, 'acks': 'all', 'enable.idempotence': True})


def send(producer_instance, event):
    errors = []
    producer_instance.produce(TOPIC, key=event['s'], value=json.dumps(event),
                              on_delivery=lambda err, msg: errors.append(str(err)) if err else None)
    if producer_instance.flush(30) or errors:
        raise RuntimeError(f'Kafka delivery failed: {errors}')


def send_page(producer_instance, events):
    errors = []
    def delivered(error, message):
        if error:
            errors.append(str(error))
    for event in events:
        while True:
            try:
                producer_instance.produce(TOPIC, key=event['s'], value=json.dumps(event),
                                          on_delivery=delivered)
                break
            except BufferError:
                producer_instance.poll(1)
        producer_instance.poll(0)
    if producer_instance.flush(60) or errors:
        raise RuntimeError(f'Kafka page delivery failed: {errors}')


def rest_events(params):
    query = urlencode({'symbol': SYMBOL, 'limit': 1000, **params})
    with urlopen(f'{REST_URL}/api/v3/aggTrades?{query}', timeout=20) as response:
        records = json.load(response)
    return [{'e': 'aggTrade', 's': SYMBOL, 'a': r['a'], 'p': r['p'],
             'q': r['q'], 'T': r['T'], 'E': r['T']} for r in records]


def reconcile(conn, producer_instance):
    row = conn.execute('SELECT last_rest_id FROM collector_state WHERE symbol = %s', (SYMBOL,)).fetchone()
    yesterday_start = (datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
                       - timedelta(days=1))
    params = {'fromId': row[0] + 1} if row else {
        'startTime': int(yesterday_start.timestamp() * 1000)}
    pages = 0
    while pages < 20:
        events = rest_events(params)
        if not events:
            return
        send_page(producer_instance, events)
        last_id = int(events[-1]['a'])
        with conn.transaction():
            conn.execute('''INSERT INTO collector_state (symbol, last_rest_id) VALUES (%s, %s)
                            ON CONFLICT (symbol) DO UPDATE SET last_rest_id = EXCLUDED.last_rest_id''',
                         (SYMBOL, last_id))
        pages += 1
        if len(events) < 1000:
            return
        params = {'fromId': last_id + 1}
    print('REST reconciliation page cap reached; continuing next cycle', flush=True)


def collect():
    ensure_topic()
    p = producer()
    with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
        while True:
            try:
                reconcile(conn, p)
                ws = websocket.create_connection(f'{WS_URL}/ws/{SYMBOL.lower()}@aggTrade', timeout=5)
                try:
                    deadline = time.monotonic() + 30
                    while time.monotonic() < deadline:
                        try:
                            event = json.loads(ws.recv())
                        except websocket.WebSocketTimeoutException:
                            continue
                        if event.get('e') == 'aggTrade':
                            send(p, event)
                finally:
                    ws.close()
            except Exception as exc:
                print(f'collector retry: {exc}', flush=True)
                time.sleep(5)


def parse_trade(payload):
    event = json.loads(payload)
    if event['e'] != 'aggTrade':
        raise ValueError('expected aggTrade')
    symbol = str(event['s']).upper()
    trade_id = int(event['a'])
    trade_time = datetime.fromtimestamp(int(event['T']) / 1000, timezone.utc)
    price, quantity = Decimal(str(event['p'])), Decimal(str(event['q']))
    if not symbol or trade_id < 0 or price <= 0 or quantity <= 0 or not price.is_finite() or not quantity.is_finite():
        raise ValueError('invalid trade')
    return symbol, trade_id, trade_time, price, quantity


def store_trades(conn, trades):
    rows = [{'symbol': symbol, 'agg_trade_id': trade_id,
             'trade_time': trade_time.isoformat(), 'price': str(price),
             'quantity': str(quantity)}
            for symbol, trade_id, trade_time, price, quantity in trades]
    with conn.transaction():
        inserted, _ = conn.execute('''
            WITH source AS (
                SELECT * FROM jsonb_to_recordset(%s::jsonb) AS x(
                    symbol text, agg_trade_id bigint, trade_time timestamptz,
                    price numeric, quantity numeric)
            ), deduplicated AS (
                SELECT DISTINCT ON (symbol, agg_trade_id) * FROM source
                ORDER BY symbol, agg_trade_id
            ), inserted AS (
                INSERT INTO raw_trades (symbol, agg_trade_id, trade_time, price, quantity)
                SELECT symbol, agg_trade_id, trade_time, price, quantity
                FROM deduplicated
                ON CONFLICT DO NOTHING
                RETURNING symbol, trade_time, quantity
            ), minute_totals AS (
                SELECT date_trunc('minute', trade_time) AS minute, symbol,
                       count(*) AS agg_count, sum(quantity) AS quantity_sum
                FROM inserted GROUP BY 1, 2
            ), updated AS (
                INSERT INTO live_minute (minute, symbol, agg_count, quantity_sum)
                SELECT minute, symbol, agg_count, quantity_sum FROM minute_totals
                ON CONFLICT (minute, symbol) DO UPDATE SET
                    agg_count = live_minute.agg_count + EXCLUDED.agg_count,
                    quantity_sum = live_minute.quantity_sum + EXCLUDED.quantity_sum,
                    updated_at = now()
                RETURNING 1
            )
            SELECT (SELECT count(*) FROM inserted), (SELECT count(*) FROM updated)
        ''', (json.dumps(rows),)).fetchone()
    return inserted


def stream():
    ensure_topic()
    consumer = Consumer({'bootstrap.servers': BOOTSTRAP, 'group.id': 'spot-postgres-v1',
                         'auto.offset.reset': 'earliest', 'enable.auto.commit': False})
    consumer.subscribe([TOPIC])
    try:
        with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
            while True:
                first = consumer.poll(1)
                if first is None:
                    continue
                messages = [first]
                while len(messages) < 500:
                    msg = consumer.poll(0)
                    if msg is None:
                        break
                    messages.append(msg)
                trades = []
                for msg in messages:
                    if msg.error():
                        raise RuntimeError(msg.error())
                    trades.append(parse_trade(msg.value()))
                inserted = store_trades(conn, trades)
                consumer.commit(message=messages[-1], asynchronous=False)
                print(f'last_offset={messages[-1].offset()} batch={len(messages)} inserted={inserted}', flush=True)
    finally:
        consumer.close()


def batch():
    with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
        with conn.transaction():
            conn.execute('''INSERT INTO daily_reports (day, symbol, agg_count, quantity_sum)
                SELECT (trade_time AT TIME ZONE 'UTC')::date, symbol, count(*), sum(quantity)
                FROM raw_trades GROUP BY 1, 2
                ON CONFLICT (day, symbol) DO UPDATE SET
                agg_count = EXCLUDED.agg_count, quantity_sum = EXCLUDED.quantity_sum,
                revision = daily_reports.revision + 1, calculated_at = now()
                WHERE daily_reports.agg_count IS DISTINCT FROM EXCLUDED.agg_count
                   OR daily_reports.quantity_sum IS DISTINCT FROM EXCLUDED.quantity_sum''')
        for row in conn.execute('SELECT day, symbol, agg_count, quantity_sum, revision FROM daily_reports ORDER BY day, symbol'):
            print(*row, sep=' | ')


def produce_demo():
    ensure_topic()
    p = producer()
    now = datetime.now(timezone.utc).replace(hour=12, minute=0, second=0, microsecond=0)
    yesterday = now - timedelta(days=1)
    events = [(1, yesterday, '1.0'), (2, yesterday, '2.0'), (3, now, '3.0'),
              (4, yesterday, '4.0'), (2, yesterday, '2.0')]
    for trade_id, when, qty in events:
        send(p, {'e': 'aggTrade', 's': 'LOCALTEST', 'a': trade_id, 'p': '100.0',
                 'q': qty, 'T': int(when.timestamp() * 1000), 'E': int(when.timestamp() * 1000)})
    print('sent 5 messages, 4 unique aggregate trades', flush=True)


if __name__ == '__main__':
    commands = {'collect': collect, 'stream': stream, 'batch': batch, 'produce-demo': produce_demo}
    if len(sys.argv) != 2 or sys.argv[1] not in commands:
        raise SystemExit(f"usage: python app.py {'|'.join(commands)}")
    commands[sys.argv[1]]()
