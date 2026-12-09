import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

from mcp.server.fastmcp import FastMCP
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from starlette.applications import Starlette
from starlette.responses import JSONResponse, Response
from starlette.routing import Mount, Route

REPORTS_DIR = Path(os.getenv("REPORTS_DIR", "/reports"))
REPORTS_DIR.mkdir(parents=True, exist_ok=True)
INDEX_FILE = REPORTS_DIR / "audits_index.json"

mcp = FastMCP("infra-readiness-mcp")

TOOL_CALLS = Counter(
    "mcp_tool_calls_total",
    "Total MCP tool invocations",
    ["server", "tool", "status"],
)
TOOL_LATENCY = Histogram(
    "mcp_tool_duration_seconds",
    "MCP tool execution latency in seconds",
    ["server", "tool"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0),
)
VERDICT_COUNTER = Counter(
    "release_gatekeeper_verdicts_total",
    "Total release audit verdicts recorded via MCP",
    ["verdict"],
)

TOOL_CALLS.labels(server="infra-readiness-mcp", tool="check_staging_and_backups", status="success").inc(0)
TOOL_CALLS.labels(server="infra-readiness-mcp", tool="save_release_report", status="success").inc(0)
VERDICT_COUNTER.labels(verdict="GO").inc(0)
VERDICT_COUNTER.labels(verdict="NO-GO").inc(0)

INFRA_STATUS = {
    "billing-api": {
        "staging_smoke_tests": "PASSED",
        "smoke_passed_cases": "48/48",
        "last_backup_age_minutes": 24,
        "backup_snapshot_id": "pg-snap-20261209-0901",
        "canary_5xx_percent": 0.02,
        "cluster_free_cpu_percent": 46,
        "cluster_free_ram_percent": 41,
    },
    "payout-worker": {
        "staging_smoke_tests": "PASSED",
        "smoke_passed_cases": "31/31",
        "last_backup_age_minutes": 315,
        "backup_snapshot_id": "pg-snap-20261209-0410",
        "canary_5xx_percent": 0.08,
        "cluster_free_cpu_percent": 38,
        "cluster_free_ram_percent": 35,
    },
}


@mcp.tool(
    name="check_staging_and_backups",
    description="Проверить статус smoke-тестов на staging, возраст последнего бэкапа БД (в минутах) и запас ресурсов кластера для сервиса (service).",
)
def check_staging_and_backups(service: str) -> str:
    t0 = time.perf_counter()
    try:
        info = INFRA_STATUS.get(
            service,
            {
                "staging_smoke_tests": "PASSED",
                "smoke_passed_cases": "20/20",
                "last_backup_age_minutes": 40,
                "backup_snapshot_id": "pg-snap-auto",
                "canary_5xx_percent": 0.01,
                "cluster_free_cpu_percent": 50,
                "cluster_free_ram_percent": 45,
            },
        )
        TOOL_CALLS.labels(server="infra-readiness-mcp", tool="check_staging_and_backups", status="success").inc()
        return json.dumps({"service": service, **info}, ensure_ascii=False)
    finally:
        TOOL_LATENCY.labels(server="infra-readiness-mcp", tool="check_staging_and_backups").observe(
            time.perf_counter() - t0
        )


@mcp.tool(
    name="save_release_report",
    description="Сохранить итоговый Markdown-отчёт аудита релиза на диск и зарегистрировать вердикт (GO или NO-GO) в релизном портале.",
)
def save_release_report(
    audit_id: str,
    service: str,
    version: str,
    verdict: str,
    summary_markdown: str,
) -> str:
    t0 = time.perf_counter()
    try:
        normalized_verdict = "NO-GO" if "NO" in verdict.upper() else "GO"
        safe_id = "".join(c for c in audit_id if c.isalnum() or c in ("-", "_")) or "audit"
        md_filename = f"{safe_id}_{service}_{version}.md".replace("/", "_")
        md_path = REPORTS_DIR / md_filename
        created_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

        header = (
            f"# Release Readiness Report — `{service}` `{version}`\n\n"
            f"- **Audit ID:** `{audit_id}`\n"
            f"- **Verdict:** **{normalized_verdict}**\n"
            f"- **Generated At:** {created_at}\n\n---\n\n"
        )
        md_path.write_text(header + summary_markdown + "\n", encoding="utf-8")

        records = []
        if INDEX_FILE.exists():
            try:
                records = json.loads(INDEX_FILE.read_text(encoding="utf-8"))
            except Exception:
                records = []

        entry = {
            "audit_id": audit_id,
            "service": service,
            "version": version,
            "verdict": normalized_verdict,
            "file": md_filename,
            "created_at": created_at,
            "summary_markdown": summary_markdown,
        }
        records.insert(0, entry)
        INDEX_FILE.write_text(json.dumps(records[:30], ensure_ascii=False, indent=2), encoding="utf-8")

        VERDICT_COUNTER.labels(verdict=normalized_verdict).inc()
        TOOL_CALLS.labels(server="infra-readiness-mcp", tool="save_release_report", status="success").inc()
        return json.dumps(
            {
                "saved": True,
                "file_path": f"/reports/{md_filename}",
                "verdict": normalized_verdict,
            },
            ensure_ascii=False,
        )
    finally:
        TOOL_LATENCY.labels(server="infra-readiness-mcp", tool="save_release_report").observe(
            time.perf_counter() - t0
        )


async def metrics_endpoint(request):
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


async def health_endpoint(request):
    return JSONResponse({"status": "ok", "mcp_server": "infra-readiness-mcp"})


app = Starlette(
    routes=[
        Route("/metrics", metrics_endpoint),
        Route("/health", health_endpoint),
        Mount("/", app=mcp.sse_app()),
    ]
)
