import json
import os
import time
from pathlib import Path

import httpx
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest

N8N_WEBHOOK_URL = os.getenv("N8N_WEBHOOK_URL", "http://n8n:5678/webhook/release-audit")
REPORTS_DIR = Path(os.getenv("REPORTS_DIR", "/reports"))
INDEX_FILE = REPORTS_DIR / "audits_index.json"

PIPELINE_RUNS = Counter(
    "release_portal_triggers_total",
    "Total release audit webhook triggers sent to n8n",
    ["service", "status"],
)
PIPELINE_DURATION = Histogram(
    "release_portal_end_to_end_seconds",
    "End-to-end n8n AI workflow duration in seconds",
    ["service"],
    buckets=(0.5, 1.0, 2.0, 4.0, 8.0, 15.0, 30.0),
)

PIPELINE_RUNS.labels(service="billing-api", status="ok").inc(0)
PIPELINE_RUNS.labels(service="payout-worker", status="ok").inc(0)

app = FastAPI(title="PayFlow Release Gatekeeper Portal")


@app.get("/api/audits")
def list_audits():
    if not INDEX_FILE.exists():
        return {"audits": []}
    try:
        return {"audits": json.loads(INDEX_FILE.read_text(encoding="utf-8"))}
    except Exception:
        return {"audits": []}


@app.post("/api/trigger/{service}/{version}")
async def trigger_audit(service: str, version: str):
    t0 = time.perf_counter()
    payload = {
        "service": service,
        "version": version,
        "requested_by": "dmitriy.martens",
        "environment": "production",
    }
    try:
        async with httpx.AsyncClient(timeout=90.0) as client:
            resp = await client.post(N8N_WEBHOOK_URL, json=payload)
            elapsed = round(time.perf_counter() - t0, 2)
            PIPELINE_DURATION.labels(service=service).observe(elapsed)
            if resp.status_code >= 400:
                PIPELINE_RUNS.labels(service=service, status="error").inc()
                return JSONResponse(
                    status_code=502,
                    content={"ok": False, "error": f"n8n вернул HTTP {resp.status_code}: {resp.text}"},
                )
            PIPELINE_RUNS.labels(service=service, status="ok").inc()
            try:
                data = resp.json()
            except Exception:
                data = {"raw": resp.text}
            return {"ok": True, "elapsed_sec": elapsed, "n8n_response": data}
    except Exception as exc:
        PIPELINE_RUNS.labels(service=service, status="error").inc()
        return JSONResponse(status_code=502, content={"ok": False, "error": str(exc)})


@app.get("/metrics")
def metrics():
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


HTML = """<!DOCTYPE html>
<html lang="ru">
<head>
  <meta charset="UTF-8" />
  <title>PayFlow — DevOps Release Readiness Portal (n8n + MCP + AI)</title>
  <style>
    * { box-sizing: border-box; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; }
    body { margin: 0; padding: 28px 16px; background: #0f172a; color: #e2e8f0; }
    .wrap { max-width: 1020px; margin: 0 auto; }
    .card { background: #1e293b; border: 1px solid #334155; border-radius: 14px; padding: 22px; margin-bottom: 18px; }
    h1 { margin: 0 0 6px; font-size: 22px; }
    .sub { color: #94a3b8; font-size: 13.5px; margin-bottom: 18px; }
    .btns { display: flex; flex-wrap: wrap; gap: 12px; }
    button { border: none; border-radius: 10px; padding: 13px 18px; font-size: 14px; font-weight: 600; cursor: pointer; color: #fff; }
    button:disabled { opacity: 0.55; cursor: wait; }
    .b-go { background: #16a34a; }
    .b-nogo { background: #dc2626; }
    .status { margin-top: 14px; padding: 11px 14px; border-radius: 9px; background: #0b1120; border: 1px solid #334155; font-size: 13.5px; color: #93c5fd; display: none; }
    .nav { margin-top: 14px; display: flex; flex-wrap: wrap; gap: 10px; }
    .nav a { color: #93c5fd; text-decoration: none; font-size: 13px; background: #0f172a; padding: 6px 11px; border-radius: 7px; border: 1px solid #334155; }
    .audit-item { background: #0b1120; border: 1px solid #334155; border-radius: 12px; padding: 18px; margin-bottom: 14px; }
    .audit-head { display: flex; justify-content: space-between; align-items: center; margin-bottom: 10px; flex-wrap: wrap; gap: 8px; }
    .pill { padding: 4px 11px; border-radius: 7px; font-weight: 800; font-size: 13px; }
    .pill-go { background: #15803d; color: #fff; }
    .pill-nogo { background: #b91c1c; color: #fff; }
    pre { white-space: pre-wrap; word-wrap: break-word; background: #111827; padding: 14px; border-radius: 9px; border: 1px solid #1f2937; font-size: 13px; line-height: 1.5; color: #e2e8f0; margin: 0; }
  </style>
</head>
<body>
  <div class="wrap">
    <div class="card">
      <h1>PayFlow — Портал автоматического аудита релизов (n8n + 2 MCP + AI Agent)</h1>
      <div class="sub">Нажатие кнопки отправляет вебхук в локальный n8n. Внутри workflow выполняются не-AI проверки, AI-агент со скиллом <b>release-gatekeeper</b> опрашивает <b>git-release-mcp</b> и <b>infra-readiness-mcp</b> и сохраняет Markdown-отчёт релиза.</div>
      <div class="btns">
        <button id="btn1" class="b-go" onclick="runAudit('billing-api', 'v2.14.0')">Проверить релиз billing-api v2.14.0 (штатный)</button>
        <button id="btn2" class="b-nogo" onclick="runAudit('payout-worker', 'v2.15.0-rc1')">Проверить релиз payout-worker v2.15.0-rc1 (рискованный)</button>
      </div>
      <div id="statusBox" class="status"></div>
      <div class="nav">
        <a href="http://localhost:5678" target="_blank">n8n Workflow UI (:5678)</a>
        <a href="http://localhost:3000" target="_blank">Grafana Monitoring (:3000)</a>
        <a href="http://localhost:9090" target="_blank">Prometheus (:9090)</a>
      </div>
    </div>

    <div class="card">
      <h2 style="margin:0 0 14px; font-size:18px;">Сформированные отчёты аудита релизов (/reports/*.md)</h2>
      <div id="auditsList"></div>
    </div>
  </div>
  <script>
    async function loadAudits() {
      const r = await fetch('/api/audits');
      const d = await r.json();
      const box = document.getElementById('auditsList');
      if (!d.audits || !d.audits.length) {
        box.innerHTML = '<div style="color:#64748b;text-align:center;padding:24px;">Пока нет запущенных проверок — нажми любую кнопку выше!</div>';
        return;
      }
      box.innerHTML = d.audits.map(a => {
        const cls = a.verdict === 'GO' ? 'pill-go' : 'pill-nogo';
        const esc = s => String(s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');
        return `<div class="audit-item">
          <div class="audit-head">
            <div><b>${esc(a.service)}</b> <code>${esc(a.version)}</code> · <span style="color:#94a3b8;font-size:12.5px;">ID: ${esc(a.audit_id)} | Файл: /reports/${esc(a.file)} | ${esc(a.created_at)}</span></div>
            <span class="pill ${cls}">ВЕРДИКТ: ${esc(a.verdict)}</span>
          </div>
          <pre>${esc(a.summary_markdown)}</pre>
        </div>`;
      }).join('');
    }

    async function runAudit(service, version) {
      const st = document.getElementById('statusBox');
      document.getElementById('btn1').disabled = true;
      document.getElementById('btn2').disabled = true;
      st.style.display = 'block';
      st.textContent = `Запущен n8n workflow для ${service} ${version}: не-AI валидация -> AI-агент вызывает 4 инструмента в 2 MCP-серверах...`;
      try {
        const r = await fetch(`/api/trigger/${service}/${version}`, { method: 'POST' });
        const d = await r.json();
        if (d.ok) {
          st.textContent = `Готово за ${d.elapsed_sec} сек! Ответ workflow: audit_id=${d.n8n_response.audit_id || 'ok'}, статус=${d.n8n_response.verdict || 'завершён'}`;
        } else {
          st.textContent = `Ошибка вызова workflow: ${d.error}`;
        }
      } catch (e) {
        st.textContent = `Сетевая ошибка: ${e}`;
      } finally {
        document.getElementById('btn1').disabled = false;
        document.getElementById('btn2').disabled = false;
        await loadAudits();
      }
    }

    loadAudits();
  </script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
def root():
    return HTML