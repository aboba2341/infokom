import asyncio
import json
import os
import random
import sys
import time
from datetime import datetime, timezone

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse, Response
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace import Status, StatusCode
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest

SERVICE_NAME = os.getenv("OTEL_SERVICE_NAME", "pulse-api")
OTLP_ENDPOINT = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://jaeger:4318").rstrip("/")

resource = Resource.create({"service.name": SERVICE_NAME})
provider = TracerProvider(resource=resource)
otlp_exporter = OTLPSpanExporter(endpoint=f"{OTLP_ENDPOINT}/v1/traces")
provider.add_span_processor(BatchSpanProcessor(otlp_exporter))
trace.set_tracer_provider(provider)
tracer = trace.get_tracer(SERVICE_NAME)

app = FastAPI(title="Pulse Demo Service")

REQUEST_COUNT = Counter(
    "pulse_http_requests_total",
    "Total incoming HTTP requests",
    ["method", "path", "status"],
)
ERROR_COUNT = Counter(
    "pulse_http_errors_total",
    "Total HTTP 5xx responses",
    ["method", "path"],
)
REQUEST_DURATION = Histogram(
    "pulse_http_duration_seconds",
    "HTTP response latency in seconds",
    ["method", "path"],
    buckets=(0.02, 0.05, 0.1, 0.25, 0.5, 1.0, 1.5, 2.0, 2.5, 3.5, 5.0),
)

# Pre-initialize series so Prometheus queries return 0 instead of No Data before first error
ERROR_COUNT.labels(method="POST", path="/api/error").inc(0)
REQUEST_COUNT.labels(method="GET", path="/", status="200").inc(0)


def current_trace_id() -> str:
    span = trace.get_current_span()
    ctx = span.get_span_context()
    if ctx and ctx.is_valid:
        return format(ctx.trace_id, "032x")
    return "0" * 32


def write_json_log(level: str, message: str, **extra) -> None:
    record = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "level": level,
        "service": SERVICE_NAME,
        "message": message,
        "trace_id": current_trace_id(),
        **extra,
    }
    sys.stdout.write(json.dumps(record, ensure_ascii=False) + "\n")
    sys.stdout.flush()


@app.middleware("http")
async def observability_middleware(request: Request, call_next):
    path = request.url.path
    if path in ("/metrics", "/favicon.ico"):
        return await call_next(request)

    started = time.perf_counter()
    status_code = 500
    try:
        response = await call_next(request)
        status_code = response.status_code
        return response
    finally:
        elapsed = time.perf_counter() - started
        REQUEST_COUNT.labels(
            method=request.method,
            path=path,
            status=str(status_code),
        ).inc()
        REQUEST_DURATION.labels(method=request.method, path=path).observe(elapsed)
        if status_code >= 500:
            ERROR_COUNT.labels(method=request.method, path=path).inc()


HTML_PAGE = """<!DOCTYPE html>
<html lang="ru">
<head>
  <meta charset="UTF-8" />
  <title>Pulse API — Стенд Observability</title>
  <style>
    * { box-sizing: border-box; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; }
    body { margin: 0; background: #0f172a; color: #e2e8f0; display: flex; justify-content: center; padding: 48px 16px; }
    .card { width: 100%; max-width: 720px; background: #1e293b; border: 1px solid #334155; border-radius: 16px; padding: 28px; box-shadow: 0 20px 40px rgba(0,0,0,0.35); }
    h1 { margin: 0 0 8px; font-size: 24px; color: #f8fafc; }
    p.sub { margin: 0 0 24px; color: #94a3b8; font-size: 14px; }
    .buttons { display: grid; grid-template-columns: repeat(3, 1fr); gap: 12px; margin-bottom: 24px; }
    button { border: none; border-radius: 10px; padding: 14px 16px; font-size: 15px; font-weight: 600; cursor: pointer; color: #fff; transition: transform 0.08s ease, opacity 0.15s; }
    button:active { transform: scale(0.97); }
    button:disabled { opacity: 0.55; cursor: wait; }
    .btn-err { background: #ef4444; }
    .btn-delay { background: #f59e0b; color: #111827; }
    .btn-load { background: #3b82f6; }
    .log-box { background: #0b1120; border: 1px solid #1e293b; border-radius: 10px; padding: 14px; min-height: 180px; max-height: 300px; overflow-y: auto; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 13px; line-height: 1.5; }
    .entry { padding: 6px 0; border-bottom: 1px solid #1e293b; }
    .entry:last-child { border-bottom: none; }
    .ok { color: #38bdf8; }
    .warn { color: #fbbf24; }
    .err { color: #f87171; }
    .links { margin-top: 18px; display: flex; flex-wrap: wrap; gap: 12px; font-size: 13px; }
    .links a { color: #93c5fd; text-decoration: none; background: #0f172a; padding: 6px 10px; border-radius: 6px; border: 1px solid #334155; }
  </style>
</head>
<body>
  <div class="card">
    <h1>Pulse API — Три кита Observability</h1>
    <p class="sub">Тестовый сервис для генерации метрик (RED), JSON-логов с trace_id и OpenTelemetry-трейсов</p>
    <div class="buttons">
      <button class="btn-err" onclick="trigger('/api/error', 'err')">Создать ошибку</button>
      <button class="btn-delay" onclick="trigger('/api/delay', 'warn')">Создать задержку</button>
      <button class="btn-load" onclick="trigger('/api/load', 'ok')">Нагрузка</button>
    </div>
    <div class="log-box" id="output">
      <div class="entry" style="color:#64748b;">Журнал событий пуст — нажми любую кнопку выше...</div>
    </div>
    <div class="links">
      <a href="/metrics" target="_blank">/metrics</a>
      <a href="http://localhost:9090" target="_blank">Prometheus (:9090)</a>
      <a href="http://localhost:3000" target="_blank">Grafana (:3000)</a>
      <a href="http://localhost:16686" target="_blank">Jaeger (:16686)</a>
      <a href="http://localhost:9093" target="_blank">Alertmanager (:9093)</a>
      <a href="http://localhost:5050" target="_blank">Webhook Receiver (:5050)</a>
    </div>
  </div>
  <script>
    let initialized = false;
    async function trigger(url, cls) {
      const box = document.getElementById('output');
      if (!initialized) { box.innerHTML = ''; initialized = true; }
      const t0 = performance.now();
      try {
        const res = await fetch(url, { method: 'POST' });
        const data = await res.json();
        const ms = Math.round(performance.now() - t0);
        const line = document.createElement('div');
        line.className = 'entry ' + cls;
        line.textContent = `[HTTP ${res.status}] ${url} (${ms} ms) | trace_id=${data.trace_id} | ${data.detail || data.message}`;
        box.prepend(line);
      } catch (e) {
        const line = document.createElement('div');
        line.className = 'entry err';
        line.textContent = `Ошибка запроса ${url}: ${e}`;
        box.prepend(line);
      }
    }
  </script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
async def index():
    write_json_log("INFO", "Открыта главная страница сервиса", path="/")
    return HTML_PAGE


@app.get("/api/ping")
async def ping():
    write_json_log("INFO", "Обработан фоновый запрос нагрузки", path="/api/ping")
    return {"status": "ok", "trace_id": current_trace_id()}


@app.post("/api/error")
async def cause_error():
    span = trace.get_current_span()
    err = RuntimeError("Simulated 500: сбой подключения к платёжному шлюзу")
    span.record_exception(err)
    span.set_status(Status(StatusCode.ERROR, str(err)))
    tid = current_trace_id()
    write_json_log(
        "ERROR",
        "Критическая ошибка при обработке запроса: платёжный шлюз недоступен",
        path="/api/error",
        http_status=500,
    )
    return JSONResponse(
        status_code=500,
        content={
            "status": "error",
            "message": "Simulated 500: платёжный шлюз не ответил",
            "trace_id": tid,
        },
    )


@app.post("/api/delay")
async def cause_delay():
    delay_sec = round(random.uniform(1.5, 2.4), 2)
    with tracer.start_as_current_span("slow-dependency") as child_span:
        child_span.set_attribute("dependency.system", "external-fraud-check")
        child_span.set_attribute("dependency.sleep_seconds", delay_sec)
        await asyncio.sleep(delay_sec)

    tid = current_trace_id()
    write_json_log(
        "WARN",
        f"Медленный ответ внешней зависимости slow-dependency ({delay_sec}s)",
        path="/api/delay",
        delay_seconds=delay_sec,
    )
    return {
        "status": "delayed",
        "message": f"Ответ задержан на {delay_sec} сек (спан slow-dependency)",
        "trace_id": tid,
    }


@app.post("/api/load")
async def cause_load():
    burst_count = 75
    tid = current_trace_id()
    write_json_log(
        "INFO",
        f"Запущена генерация всплеска нагрузки ({burst_count} запросов)",
        path="/api/load",
        burst_requests=burst_count,
    )

    async def _run_burst():
        async with httpx.AsyncClient(base_url="http://127.0.0.1:8080", timeout=10.0) as client:
            batch_size = 25
            for _ in range(burst_count // batch_size):
                await asyncio.gather(*(client.get("/api/ping") for _ in range(batch_size)))
                await asyncio.sleep(0.2)

    asyncio.create_task(_run_burst())
    return {
        "status": "load_started",
        "message": f"Отправлена пачка из {burst_count} запросов для скачка RPS",
        "trace_id": tid,
    }


@app.get("/metrics")
async def metrics():
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


FastAPIInstrumentor.instrument_app(app, excluded_urls="metrics,favicon.ico")
