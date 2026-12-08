import os
import random
from datetime import datetime, timezone

import psycopg
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse

PG_DB = os.getenv("PG_DB", "telemetry_db")
PG_USER = os.getenv("PG_USER", "iot_admin")
PG_PASSWORD = os.getenv("PG_PASSWORD", "iot_secret_pass")
PRIMARY_HOST = os.getenv("PRIMARY_HOST", "pg-primary")
REPLICA_HOST = os.getenv("REPLICA_HOST", "pg-replica")

SENSORS = [
    ("DC-RACK-01", "Температура", 21.0, 29.5, "°C"),
    ("DC-RACK-02", "Влажность", 38.0, 56.0, "%"),
    ("UPS-MAIN-A", "Нагрузка ИБП", 42.0, 88.0, "%"),
    ("CHILLER-03", "Температура хладагента", 7.2, 12.8, "°C"),
    ("NET-CORE-1", "Температура ASIC", 48.0, 67.0, "°C"),
]

app = FastAPI(title="Telemetry Read/Write Split Service")


def make_dsn(host: str) -> str:
    return (
        f"host={host} port=5432 dbname={PG_DB} "
        f"user={PG_USER} password={PG_PASSWORD} connect_timeout=2"
    )


def inspect_state() -> dict:
    primary_info = {"host": PRIMARY_HOST, "online": False, "in_recovery": None, "count": None, "wal_lag_bytes": 0, "error": None}
    replica_info = {"host": REPLICA_HOST, "online": False, "in_recovery": None, "count": None, "rows": [], "error": None}

    try:
        with psycopg.connect(make_dsn(PRIMARY_HOST)) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT pg_is_in_recovery(), (SELECT COUNT(*) FROM sensor_readings);")
                in_rec, cnt = cur.fetchone()
                primary_info["online"] = True
                primary_info["in_recovery"] = bool(in_rec)
                primary_info["count"] = int(cnt)
                if not in_rec:
                    cur.execute(
                        """
                        SELECT COALESCE(MAX(pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn)), 0)
                        FROM pg_stat_replication;
                        """
                    )
                    lag_b = cur.fetchone()[0]
                    primary_info["wal_lag_bytes"] = int(lag_b or 0)
    except Exception as exc:
        primary_info["error"] = str(exc).strip()

    try:
        with psycopg.connect(make_dsn(REPLICA_HOST)) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT pg_is_in_recovery(), (SELECT COUNT(*) FROM sensor_readings);")
                in_rec, cnt = cur.fetchone()
                replica_info["online"] = True
                replica_info["in_recovery"] = bool(in_rec)
                replica_info["count"] = int(cnt)
                cur.execute(
                    """
                    SELECT id, sensor_code, metric_type, reading_value, unit, COALESCE(note, ''),
                           to_char(recorded_at AT TIME ZONE 'UTC', 'HH24:MI:SS.MS UTC')
                    FROM sensor_readings
                    ORDER BY id DESC
                    LIMIT 15;
                    """
                )
                replica_info["rows"] = [
                    {
                        "id": r[0],
                        "sensor_code": r[1],
                        "metric_type": r[2],
                        "reading_value": float(r[3]),
                        "unit": r[4],
                        "note": r[5],
                        "recorded_at": r[6],
                    }
                    for r in cur.fetchall()
                ]
    except Exception as exc:
        replica_info["error"] = str(exc).strip()

    row_lag = 0
    if primary_info["count"] is not None and replica_info["count"] is not None:
        row_lag = max(0, primary_info["count"] - replica_info["count"])

    return {
        "primary": primary_info,
        "replica": replica_info,
        "row_lag": row_lag,
        "checked_at": datetime.now(timezone.utc).strftime("%H:%M:%S.%f")[:-3] + " UTC",
    }


@app.get("/api/state")
def api_state():
    return inspect_state()


@app.post("/api/record")
def create_single_record():
    code, mtype, vmin, vmax, unit = random.choice(SENSORS)
    val = round(random.uniform(vmin, vmax), 2)
    try:
        with psycopg.connect(make_dsn(PRIMARY_HOST)) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO sensor_readings (sensor_code, metric_type, reading_value, unit, note)
                    VALUES (%s, %s, %s, %s, %s)
                    RETURNING id;
                    """,
                    (code, mtype, val, unit, f"Запись через PRIMARY_HOST={PRIMARY_HOST}"),
                )
                new_id = cur.fetchone()[0]
            conn.commit()
        return {"ok": True, "inserted_id": new_id, "host": PRIMARY_HOST, "state": inspect_state()}
    except Exception as exc:
        return JSONResponse(
            status_code=503,
            content={
                "ok": False,
                "error": f"Не удалось записать в PRIMARY ({PRIMARY_HOST}:5432): {exc}",
                "state": inspect_state(),
            },
        )


@app.post("/api/load")
def pour_load(batch_size: int = 5000):
    batch_size = max(100, min(batch_size, 20000))
    rows_to_insert = []
    for i in range(batch_size):
        code, mtype, vmin, vmax, unit = SENSORS[i % len(SENSORS)]
        val = round(random.uniform(vmin, vmax), 2)
        rows_to_insert.append(
            (code, mtype, val, unit, f"Пакетная нагрузка #{i + 1} (проверка WAL-репликации)")
        )

    try:
        with psycopg.connect(make_dsn(PRIMARY_HOST)) as conn:
            with conn.cursor() as cur:
                with cur.copy(
                    "COPY sensor_readings (sensor_code, metric_type, reading_value, unit, note) FROM STDIN"
                ) as copy:
                    for row in rows_to_insert:
                        copy.write_row(row)
            conn.commit()
        # Immediately inspect state right after commit to catch replica lag
        return {"ok": True, "inserted": batch_size, "host": PRIMARY_HOST, "state": inspect_state()}
    except Exception as exc:
        return JSONResponse(
            status_code=503,
            content={
                "ok": False,
                "error": f"Ошибка пакетной записи в PRIMARY ({PRIMARY_HOST}:5432): {exc}",
                "state": inspect_state(),
            },
        )


HTML = """<!DOCTYPE html>
<html lang="ru">
<head>
  <meta charset="UTF-8" />
  <title>Telemetry Hub — PostgreSQL Read/Write Split</title>
  <style>
    * { box-sizing: border-box; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; }
    body { margin: 0; padding: 28px 16px; background: #0f172a; color: #e2e8f0; }
    .wrap { max-width: 1020px; margin: 0 auto; }
    .card { background: #1e293b; border: 1px solid #334155; border-radius: 14px; padding: 22px; margin-bottom: 16px; }
    h1 { margin: 0 0 6px; font-size: 22px; }
    .sub { color: #94a3b8; font-size: 13px; margin-bottom: 16px; }
    .nodes { display: grid; grid-template-columns: 1fr 1fr; gap: 14px; margin-bottom: 16px; }
    .node { background: #0b1120; border: 1px solid #334155; border-radius: 11px; padding: 14px 16px; }
    .node h3 { margin: 0 0 8px; font-size: 15px; display: flex; justify-content: space-between; align-items: center; }
    .pill { padding: 3px 9px; border-radius: 6px; font-size: 12px; font-weight: 700; }
    .ok { background: #15803d; color: #fff; }
    .err { background: #dc2626; color: #fff; }
    .promo { background: #7c3aed; color: #fff; }
    .btns { display: flex; flex-wrap: wrap; gap: 10px; }
    button { border: none; border-radius: 9px; padding: 12px 18px; font-size: 14px; font-weight: 600; cursor: pointer; color: #fff; }
    .b-write { background: #2563eb; }
    .b-load { background: #d97706; }
    .b-read { background: #059669; }
    .banner { padding: 13px 16px; border-radius: 10px; margin-top: 14px; font-size: 14px; font-weight: 600; display: none; }
    .banner-lag { background: #78350f; border: 1px solid #f59e0b; color: #fef3c7; display: block; }
    .banner-err { background: #7f1d1d; border: 1px solid #ef4444; color: #fee2e2; display: block; }
    .banner-ok { background: #064e3b; border: 1px solid #10b981; color: #d1fae5; display: block; }
    table { width: 100%; border-collapse: collapse; font-size: 13.5px; }
    th, td { text-align: left; padding: 9px 11px; border-bottom: 1px solid #334155; }
    th { color: #94a3b8; font-size: 12px; text-transform: uppercase; }
    .links { margin-top: 12px; display: flex; gap: 10px; }
    .links a { color: #93c5fd; font-size: 13px; text-decoration: none; background: #0f172a; padding: 6px 10px; border-radius: 7px; border: 1px solid #334155; }
  </style>
</head>
<body>
  <div class="wrap">
    <div class="card">
      <h1>Telemetry Hub — Потоковая репликация PostgreSQL (Read/Write Split)</h1>
      <div class="sub" id="checkedAt">Проверка состояния кластера...</div>

      <div class="nodes">
        <div class="node" id="primaryCard"></div>
        <div class="node" id="replicaCard"></div>
      </div>

      <div class="btns">
        <button class="b-write" onclick="createOne()">Создать запись (→ Primary)</button>
        <button class="b-load" onclick="pourLoad()">Налить нагрузку: +5000 записей (→ Primary)</button>
        <button class="b-read" onclick="refreshState()">Обновить список «Записи» (← Replica)</button>
      </div>

      <div id="alertBox"></div>

      <div class="links">
        <a href="http://localhost:3000" target="_blank">Grafana Monitoring (:3000)</a>
        <a href="http://localhost:9090" target="_blank">Prometheus (:9090)</a>
      </div>
    </div>

    <div class="card">
      <h2 style="margin:0 0 12px; font-size:18px;" id="tableTitle">Записи (чтение строго с реплики)</h2>
      <table>
        <thead>
          <tr><th>ID</th><th>Датчик</th><th>Параметр</th><th>Значение</th><th>Примечание</th><th>Время записи</th></tr>
        </thead>
        <tbody id="rows"></tbody>
      </table>
    </div>
  </div>
  <script>
    function render(state, customErr) {
      const p = state.primary;
      const r = state.replica;
      document.getElementById('checkedAt').textContent =
        `Последний срез: ${state.checked_at} | Запись → ${p.host}:5432 | Чтение → ${r.host}:5432`;

      document.getElementById('primaryCard').innerHTML = p.online
        ? `<h3><span>Узел записи (PRIMARY_HOST: <b>${p.host}</b>)</span><span class="pill ok">ONLINE (Primary)</span></h3>
           <div style="font-size:14px;">Всего записей в Primary: <b>${p.count}</b><br/>
           <span style="color:#94a3b8;font-size:13px;">pg_is_in_recovery: ${p.in_recovery} | WAL replay lag: <b>${(p.wal_lag_bytes / 1024).toFixed(1)} KB</b> (${p.wal_lag_bytes} B)</span></div>`
        : `<h3><span>Узел записи (PRIMARY_HOST: <b>${p.host}</b>)</span><span class="pill err">OFFLINE (УПАЛ)</span></h3>
           <div style="color:#fca5a5;font-size:13px;">Соединение разорвано: ${p.error}</div>`;

      const repRole = !r.online ? 'OFFLINE' : (r.in_recovery ? 'Standby Replica (Read-Only)' : 'PROMOTED PRIMARY (Read-Write)');
      const repClass = !r.online ? 'err' : (r.in_recovery ? 'ok' : 'promo');
      document.getElementById('replicaCard').innerHTML = r.online
        ? `<h3><span>Узел чтения (REPLICA_HOST: <b>${r.host}</b>)</span><span class="pill ${repClass}">${repRole}</span></h3>
           <div style="font-size:14px;">Видно записей на реплике: <b>${r.count}</b><br/>
           <span style="color:#94a3b8;font-size:13px;">pg_is_in_recovery: ${r.in_recovery}</span></div>`
        : `<h3><span>Узел чтения (REPLICA_HOST: <b>${r.host}</b>)</span><span class="pill err">OFFLINE</span></h3>
           <div style="color:#fca5a5;font-size:13px;">${r.error}</div>`;

      const box = document.getElementById('alertBox');
      if (customErr) {
        box.className = 'banner banner-err';
        box.textContent = customErr + ' (При этом чтение старых данных с реплики ниже продолжает работать!)';
      } else if (state.row_lag > 0 || p.wal_lag_bytes > 0) {
        box.className = 'banner banner-lag';
        box.textContent = `ПОЙМАН REPLICATION LAG! В Primary уже ${p.count} записей, а при чтении с Replica видно только ${r.count} (отставание: ${state.row_lag} записей, не проиграно WAL: ${(p.wal_lag_bytes / 1024).toFixed(1)} KB). Подожди ~6 секунд и нажми «Обновить список»!`;
      } else if (p.online && r.online) {
        box.className = 'banner banner-ok';
        box.textContent = p.host === r.host
          ? `Failover завершён! Запись и чтение работают на повышенном узле ${p.host} (всего записей: ${p.count}).`
          : `Реплика полностью синхронизирована с Primary (записей: ${r.count}, отставание: 0 B).`;
      } else {
        box.style.display = 'none';
      }

      document.getElementById('tableTitle').textContent =
        `Записи из базы (прочитано с ${r.host}: всего ${r.count ?? 0}, показаны последние 15)`;
      const tbody = document.getElementById('rows');
      if (!r.rows || !r.rows.length) {
        tbody.innerHTML = `<tr><td colspan="6" style="text-align:center;color:#64748b;padding:20px;">Нет данных</td></tr>`;
        return;
      }
      tbody.innerHTML = r.rows.map(item => `
        <tr>
          <td><b>#${item.id}</b></td>
          <td><b>${item.sensor_code}</b></td>
          <td>${item.metric_type}</td>
          <td><b>${item.reading_value} ${item.unit}</b></td>
          <td style="color:#94a3b8;">${item.note}</td>
          <td style="color:#94a3b8;">${item.recorded_at}</td>
        </tr>
      `).join('');
    }

    async function refreshState() {
      const res = await fetch('/api/state');
      const state = await res.json();
      render(state, null);
    }

    async function createOne() {
      const res = await fetch('/api/record', { method: 'POST' });
      const data = await res.json();
      render(data.state, data.ok ? null : data.error);
    }

    async function pourLoad() {
      const res = await fetch('/api/load', { method: 'POST' });
      const data = await res.json();
      render(data.state, data.ok ? null : data.error);
    }

    refreshState();
  </script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
def index():
    return HTML
