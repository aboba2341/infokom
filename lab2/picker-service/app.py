import asyncio
import json
import os
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from aiokafka import AIOKafkaConsumer, ConsumerRebalanceListener
from fastapi import FastAPI
from fastapi.responses import HTMLResponse

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "orders")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "order-pickers")
INSTANCE_NAME = os.getenv("INSTANCE_NAME", "picker-1")
AUTO_START = os.getenv("AUTO_START_CONSUMER", "true").lower() == "true"

PROCESSED = deque(maxlen=80)
STATE = {
    "running": False,
    "partitions": [],
    "processed_count": 0,
}

worker_task: asyncio.Task | None = None
stop_event: asyncio.Event | None = None


class RebalanceTracker(ConsumerRebalanceListener):
    async def on_partitions_revoked(self, revoked):
        STATE["partitions"] = []

    async def on_partitions_assigned(self, assigned):
        STATE["partitions"] = sorted(tp.partition for tp in assigned)


async def consume_loop(halt: asyncio.Event):
    consumer = AIOKafkaConsumer(
        bootstrap_servers=KAFKA_BROKER,
        group_id=KAFKA_GROUP_ID,
        client_id=INSTANCE_NAME,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        session_timeout_ms=10000,
        heartbeat_interval_ms=3000,
    )
    for _ in range(30):
        if halt.is_set():
            return
        try:
            await consumer.start()
            break
        except Exception:
            await asyncio.sleep(1.5)
    else:
        STATE["running"] = False
        return

    consumer.subscribe([KAFKA_TOPIC], listener=RebalanceTracker())
    STATE["running"] = True
    try:
        while not halt.is_set():
            batch = await consumer.getmany(timeout_ms=600, max_records=10)
            STATE["partitions"] = sorted(tp.partition for tp in consumer.assignment())
            for tp, messages in batch.items():
                for msg in messages:
                    if halt.is_set():
                        break
                    try:
                        payload = json.loads(msg.value.decode("utf-8"))
                    except Exception:
                        payload = {"order_id": "RAW", "items": [msg.value.decode("utf-8", "replace")]}

                    # Simulate order assembly work
                    await asyncio.sleep(0.25)
                    await consumer.commit()

                    entry = {
                        "order_id": payload.get("order_id", "?"),
                        "customer": payload.get("customer", "—"),
                        "items": payload.get("items", []),
                        "partition": msg.partition,
                        "offset": msg.offset,
                        "instance": INSTANCE_NAME,
                        "assembled_at": datetime.now(timezone.utc).strftime("%H:%M:%S UTC"),
                    }
                    PROCESSED.appendleft(entry)
                    STATE["processed_count"] += 1
    finally:
        STATE["running"] = False
        STATE["partitions"] = []
        try:
            await consumer.stop()
        except Exception:
            pass


async def start_worker():
    global worker_task, stop_event
    if worker_task and not worker_task.done():
        return
    stop_event = asyncio.Event()
    worker_task = asyncio.create_task(consume_loop(stop_event))


async def stop_worker():
    global worker_task, stop_event
    if stop_event:
        stop_event.set()
    if worker_task:
        try:
            await asyncio.wait_for(worker_task, timeout=6.0)
        except Exception:
            worker_task.cancel()
    worker_task = None
    STATE["running"] = False
    STATE["partitions"] = []


@asynccontextmanager
async def lifespan(app: FastAPI):
    if AUTO_START:
        await start_worker()
    yield
    await stop_worker()


app = FastAPI(title=f"Picker Service ({INSTANCE_NAME})", lifespan=lifespan)


@app.post("/api/start")
async def api_start():
    await start_worker()
    return {"instance": INSTANCE_NAME, "running": True}


@app.post("/api/stop")
async def api_stop():
    await stop_worker()
    return {"instance": INSTANCE_NAME, "running": False}


@app.post("/api/clear")
async def api_clear():
    PROCESSED.clear()
    return {"cleared": True}


@app.get("/api/state")
async def api_state():
    return {
        "instance": INSTANCE_NAME,
        "group_id": KAFKA_GROUP_ID,
        "topic": KAFKA_TOPIC,
        "running": STATE["running"],
        "partitions": STATE["partitions"],
        "processed_count": STATE["processed_count"],
        "orders": list(PROCESSED),
    }


HTML = """<!DOCTYPE html>
<html lang="ru">
<head>
  <meta charset="UTF-8" />
  <title>Picker Service — Сборщик заказов</title>
  <style>
    * { box-sizing: border-box; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; }
    body { margin: 0; padding: 32px 16px; background: #0f172a; color: #e2e8f0; }
    .container { max-width: 960px; margin: 0 auto; }
    .card { background: #1e293b; border: 1px solid #334155; border-radius: 14px; padding: 22px; margin-bottom: 18px; }
    h1 { margin: 0 0 8px; font-size: 22px; }
    .chips { display: flex; flex-wrap: wrap; gap: 10px; margin: 12px 0 16px; }
    .chip { background: #0f172a; border: 1px solid #334155; border-radius: 8px; padding: 8px 12px; font-size: 13px; }
    .status-on { background: #15803d; color: #fff; border-color: #16a34a; font-weight: 700; }
    .status-off { background: #b91c1c; color: #fff; border-color: #dc2626; font-weight: 700; }
    .status-idle { background: #b45309; color: #fff; border-color: #d97706; font-weight: 700; }
    .btns { display: flex; gap: 10px; flex-wrap: wrap; }
    button { border: none; border-radius: 8px; padding: 10px 15px; font-size: 13px; font-weight: 600; cursor: pointer; color: #fff; }
    .btn-on { background: #16a34a; }
    .btn-off { background: #dc2626; }
    .btn-clr { background: #475569; }
    table { width: 100%; border-collapse: collapse; font-size: 14px; }
    th, td { text-align: left; padding: 10px 12px; border-bottom: 1px solid #334155; }
    th { color: #94a3b8; font-size: 12px; text-transform: uppercase; }
    .badge { display: inline-block; padding: 3px 9px; border-radius: 6px; font-weight: 700; font-size: 12px; }
    .p0 { background: #1d4ed8; color: #fff; }
    .p1 { background: #047857; color: #fff; }
    .p2 { background: #b45309; color: #fff; }
  </style>
</head>
<body>
  <div class="container">
    <div class="card">
      <h1 id="title">picker-service</h1>
      <div class="chips" id="chips"></div>
      <div class="btns">
        <button class="btn-on" onclick="act('start')">Подключить к группе</button>
        <button class="btn-off" onclick="act('stop')">Отключить (имитация падения)</button>
        <button class="btn-clr" onclick="act('clear')">Очистить экран</button>
      </div>
    </div>
    <div class="card">
      <h2 style="margin:0 0 14px; font-size:18px;">Собранные этим экземпляром заказы</h2>
      <table>
        <thead>
          <tr><th>Order ID</th><th>Товары</th><th>Partition</th><th>Offset</th><th>Экземпляр</th><th>Время сборки</th></tr>
        </thead>
        <tbody id="rows"></tbody>
      </table>
    </div>
  </div>
  <script>
    async function act(cmd) {
      await fetch('/api/' + cmd, { method: 'POST' });
      await refresh();
    }
    async function refresh() {
      const r = await fetch('/api/state');
      const d = await r.json();
      document.title = `${d.instance} — Picker Service`;
      document.getElementById('title').textContent = `Сборщик заказов: ${d.instance}`;
      let stateChip = '';
      if (!d.running) {
        stateChip = `<div class="chip status-off">ОСТАНОВЛЕН (не в группе)</div>`;
      } else if (d.partitions.length === 0) {
        stateChip = `<div class="chip status-idle">ПРОСТАИВАЕТ: 0 партиций (консьюмеров больше, чем партиций!)</div>`;
      } else {
        stateChip = `<div class="chip status-on">АКТИВЕН | Партиции: [${d.partitions.join(', ')}]</div>`;
      }
      document.getElementById('chips').innerHTML = `
        ${stateChip}
        <div class="chip">Группа: <b>${d.group_id}</b></div>
        <div class="chip">Топик: <b>${d.topic}</b></div>
        <div class="chip">Всего собрано: <b>${d.processed_count}</b></div>
      `;
      const tbody = document.getElementById('rows');
      if (!d.orders.length) {
        tbody.innerHTML = `<tr><td colspan="6" style="color:#64748b;text-align:center;padding:22px;">Пока нет обработанных заказов на экране</td></tr>`;
        return;
      }
      tbody.innerHTML = d.orders.map(o => `
        <tr>
          <td><b>${o.order_id}</b></td>
          <td>${o.items.join(', ')}</td>
          <td><span class="badge p${o.partition % 3}">Partition ${o.partition}</span></td>
          <td><b>#${o.offset}</b></td>
          <td><b>${o.instance}</b></td>
          <td style="color:#94a3b8;">${o.assembled_at}</td>
        </tr>
      `).join('');
    }
    refresh();
    setInterval(refresh, 1500);
  </script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
async def root():
    return HTML
