import asyncio
import json
import os
import random
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import httpx
from aiokafka import AIOKafkaProducer
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "orders")
PICKER_URLS = [
    u.strip()
    for u in os.getenv(
        "PICKER_URLS",
        "http://picker-1:8000,http://picker-2:8000,http://picker-3:8000,http://picker-4:8000",
    ).split(",")
    if u.strip()
]

CATALOG = [
    ("Механическая клавиатура Keychron", 8900),
    ("SSD NVMe 1 ТБ", 7400),
    ("Монитор 27\" IPS", 21900),
    ("USB-C хаб 7-в-1", 2600),
    ("Беспроводная мышь Logitech", 4500),
    ("Наушники с шумоподавлением", 12300),
    ("Коврик для стола XL", 1400),
    ("Веб-камера FullHD", 3800),
]

CUSTOMERS = ["Алексей", "Мария", "Дмитрий", "Екатерина", "Илья", "София"]

SENT_ORDERS = deque(maxlen=60)
ORDER_SEQ = 1000
RR_INDEX = 0
producer: AIOKafkaProducer | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global producer
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BROKER)
    for _ in range(30):
        try:
            await producer.start()
            break
        except Exception:
            await asyncio.sleep(1.5)
    yield
    if producer:
        await producer.stop()


app = FastAPI(title="User Order Service", lifespan=lifespan)


async def publish_single_order() -> dict:
    global ORDER_SEQ, RR_INDEX
    ORDER_SEQ += 1
    order_id = f"ORD-{ORDER_SEQ}"
    chosen = random.sample(CATALOG, k=random.randint(1, 3))
    items = [name for name, _ in chosen]
    total_rub = sum(price for _, price in chosen)
    payload = {
        "order_id": order_id,
        "customer": random.choice(CUSTOMERS),
        "items": items,
        "total_rub": total_rub,
        "created_at": datetime.now(timezone.utc).strftime("%H:%M:%S UTC"),
    }

    parts = sorted(await producer.partitions_for(KAFKA_TOPIC))
    target_partition = parts[RR_INDEX % len(parts)] if parts else None
    RR_INDEX += 1

    meta = await producer.send_and_wait(
        KAFKA_TOPIC,
        value=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        key=order_id.encode("utf-8"),
        partition=target_partition,
    )
    record = {
        **payload,
        "topic": meta.topic,
        "partition": meta.partition,
        "offset": meta.offset,
    }
    SENT_ORDERS.appendleft(record)
    return record


@app.post("/api/orders")
async def create_order(count: int = 1):
    created = []
    for _ in range(max(1, min(count, 20))):
        created.append(await publish_single_order())
    return {"created": created, "total_sent": len(SENT_ORDERS)}


@app.get("/api/orders")
async def list_orders():
    return {"topic": KAFKA_TOPIC, "broker": KAFKA_BROKER, "orders": list(SENT_ORDERS)}


@app.post("/api/pickers/mode/{mode}")
async def set_pickers_mode(mode: str):
    if mode == "two":
        active_count = 2
    elif mode == "four":
        active_count = 4
    elif mode == "none":
        active_count = 0
    else:
        return JSONResponse(status_code=400, content={"error": "unknown mode"})

    results = []
    async with httpx.AsyncClient(timeout=8.0) as client:
        for idx, base_url in enumerate(PICKER_URLS):
            action = "start" if idx < active_count else "stop"
            try:
                r = await client.post(f"{base_url}/api/{action}")
                results.append(r.json())
            except Exception as exc:
                results.append({"url": base_url, "error": str(exc)})
    return {"mode": mode, "pickers": results}


HTML = """<!DOCTYPE html>
<html lang="ru">
<head>
  <meta charset="UTF-8" />
  <title>User Service — Создание заказов (Kafka Producer)</title>
  <style>
    * { box-sizing: border-box; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; }
    body { margin: 0; padding: 32px 16px; background: #0f172a; color: #e2e8f0; }
    .container { max-width: 980px; margin: 0 auto; }
    .card { background: #1e293b; border: 1px solid #334155; border-radius: 14px; padding: 24px; margin-bottom: 18px; }
    h1 { margin: 0 0 6px; font-size: 23px; }
    .sub { color: #94a3b8; font-size: 14px; margin-bottom: 18px; }
    .btns { display: flex; flex-wrap: wrap; gap: 10px; margin-bottom: 14px; }
    button { border: none; border-radius: 9px; padding: 12px 18px; font-size: 14px; font-weight: 600; cursor: pointer; color: #fff; }
    .btn-primary { background: #2563eb; }
    .btn-batch { background: #0ea5e9; }
    .btn-mode2 { background: #16a34a; }
    .btn-mode4 { background: #7c3aed; }
    .btn-mode0 { background: #dc2626; }
    .nav { display: flex; flex-wrap: wrap; gap: 8px; margin-top: 10px; }
    .nav a { color: #93c5fd; background: #0f172a; border: 1px solid #334155; padding: 6px 11px; border-radius: 7px; text-decoration: none; font-size: 13px; }
    table { width: 100%; border-collapse: collapse; font-size: 14px; }
    th, td { text-align: left; padding: 10px 12px; border-bottom: 1px solid #334155; }
    th { color: #94a3b8; font-size: 12px; text-transform: uppercase; }
    .badge { display: inline-block; padding: 3px 9px; border-radius: 6px; font-weight: 700; font-size: 12px; }
    .p0 { background: #1d4ed8; color: #fff; }
    .p1 { background: #047857; color: #fff; }
    .p2 { background: #b45309; color: #fff; }
    .status-note { font-size: 13px; color: #38bdf8; margin-top: 6px; min-height: 18px; }
  </style>
</head>
<body>
  <div class="container">
    <div class="card">
      <h1>user-service — Оформление заказов (Kafka Producer)</h1>
      <div class="sub" id="meta">Топик: orders | Брокер: kafka:29092</div>
      <div class="btns">
        <button class="btn-primary" onclick="sendOrder(1)">Создать заказ</button>
        <button class="btn-batch" onclick="sendOrder(6)">Создать пачку (6 заказов)</button>
      </div>
      <div style="border-top:1px solid #334155; padding-top:14px; margin-top:10px;">
        <div style="font-size:13px; color:#94a3b8; margin-bottom:8px;">Быстрое переключение числа активных сборщиков в группе <b>order-pickers</b>:</div>
        <div class="btns">
          <button class="btn-mode2" onclick="setMode('two')">2 сборщика (штатно)</button>
          <button class="btn-mode4" onclick="setMode('four')">4 сборщика (> партиций)</button>
          <button class="btn-mode0" onclick="setMode('none')">Выключить сборщиков (деплой / для Reset Offsets)</button>
        </div>
        <div class="status-note" id="modeStatus"></div>
      </div>
      <div class="nav">
        <a href="http://localhost:8002" target="_blank">picker-1 (:8002)</a>
        <a href="http://localhost:8003" target="_blank">picker-2 (:8003)</a>
        <a href="http://localhost:8004" target="_blank">picker-3 (:8004)</a>
        <a href="http://localhost:8005" target="_blank">picker-4 (:8005)</a>
        <a href="http://localhost:8080" target="_blank">Kafka UI (:8080)</a>
        <a href="http://localhost:3000" target="_blank">Grafana (:3000)</a>
      </div>
    </div>

    <div class="card">
      <h2 style="margin:0 0 14px; font-size:18px;">Отправленные в Kafka заказы</h2>
      <table>
        <thead>
          <tr><th>Order ID</th><th>Клиент</th><th>Товары</th><th>Сумма</th><th>Partition</th><th>Offset</th><th>Время</th></tr>
        </thead>
        <tbody id="rows">
          <tr><td colspan="7" style="color:#64748b;text-align:center;padding:22px;">Нажми «Создать заказ», чтобы отправить первое событие в Kafka</td></tr>
        </tbody>
      </table>
    </div>
  </div>
  <script>
    async function sendOrder(n) {
      await fetch('/api/orders?count=' + n, { method: 'POST' });
      await loadOrders();
    }
    async function setMode(m) {
      const el = document.getElementById('modeStatus');
      el.textContent = 'Переключаю состав consumer group...';
      const r = await fetch('/api/pickers/mode/' + m, { method: 'POST' });
      const data = await r.json();
      const labels = { two: 'Активны 2 сборщика (picker-1 и picker-2)', four: 'Активны все 4 сборщика (проверь :8002–:8005 — один останется без партиций!)', none: 'Все сборщики отключены от группы (группа EMPTY — копится Lag / можно делать Reset Offsets в Kafka UI)' };
      el.textContent = labels[m] || JSON.stringify(data);
    }
    async function loadOrders() {
      const r = await fetch('/api/orders');
      const data = await r.json();
      document.getElementById('meta').textContent = `Топик: ${data.topic} | Брокер: ${data.broker} | Всего отправлено: ${data.orders.length}`;
      const tbody = document.getElementById('rows');
      if (!data.orders.length) return;
      tbody.innerHTML = data.orders.map(o => `
        <tr>
          <td><b>${o.order_id}</b></td>
          <td>${o.customer}</td>
          <td>${o.items.join(', ')}</td>
          <td>${o.total_rub} ₽</td>
          <td><span class="badge p${o.partition % 3}">Partition ${o.partition}</span></td>
          <td><b>#${o.offset}</b></td>
          <td style="color:#94a3b8;">${o.created_at}</td>
        </tr>
      `).join('');
    }
    loadOrders();
    setInterval(loadOrders, 2500);
  </script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
async def root():
    return HTML
