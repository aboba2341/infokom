import json
import time
from mcp.server.fastmcp import FastMCP
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from starlette.applications import Starlette
from starlette.responses import JSONResponse, Response
from starlette.routing import Mount, Route

mcp = FastMCP("git-release-mcp")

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

TOOL_CALLS.labels(server="git-release-mcp", tool="get_release_commits", status="success").inc(0)
TOOL_CALLS.labels(server="git-release-mcp", tool="inspect_db_migrations", status="success").inc(0)

RELEASES = {
    ("billing-api", "v2.14.0"): {
        "commits": [
            {
                "sha": "a91f4c2",
                "author": "ivan.petrov",
                "title": "feat(fx): кэширование курсов валют ЦБ в Redis с TTL 5 минут",
                "files_changed": 4,
            },
            {
                "sha": "c48b019",
                "author": "anna.sokolova",
                "title": "perf(invoices): неблокирующий индекс по org_id и created_at",
                "files_changed": 2,
            },
            {
                "sha": "e72d310",
                "author": "ivan.petrov",
                "title": "fix(rounding): исправлено банковское округление НДС в копейках",
                "files_changed": 3,
            },
        ],
        "migrations": {
            "has_migrations": True,
            "files": ["migrations/20261209_01_add_idx_invoices.sql"],
            "sql_preview": "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_invoices_org_created ON invoices (org_id, created_at);",
            "destructive_ops": [],
            "uses_concurrently": True,
            "risk_level": "LOW",
        },
    },
    ("payout-worker", "v2.15.0-rc1"): {
        "commits": [
            {
                "sha": "f10d88a",
                "author": "max.volkov",
                "title": "refactor(payouts): переход на новый формат реквизитов СБП",
                "files_changed": 7,
            },
            {
                "sha": "b94e112",
                "author": "max.volkov",
                "title": "chore(db): удаление устаревшей колонки legacy_iban и индекс статуса",
                "files_changed": 2,
            },
        ],
        "migrations": {
            "has_migrations": True,
            "files": ["migrations/20261209_02_drop_legacy_iban.sql"],
            "sql_preview": "ALTER TABLE payouts DROP COLUMN legacy_iban; CREATE INDEX idx_payouts_status ON payouts (status);",
            "destructive_ops": [
                "DROP COLUMN legacy_iban (ломает обратную совместимость при откате старых подов)",
                "CREATE INDEX idx_payouts_status без CONCURRENTLY (блокирует таблицу payouts на запись)",
            ],
            "uses_concurrently": False,
            "risk_level": "CRITICAL",
        },
    },
}


@mcp.tool(
    name="get_release_commits",
    description="Получить список коммитов, авторов и изменений для заданного микросервиса (service) и версии релиза (version).",
)
def get_release_commits(service: str, version: str) -> str:
    t0 = time.perf_counter()
    try:
        data = RELEASES.get((service, version))
        if not data:
            result = {
                "service": service,
                "version": version,
                "commits": [
                    {
                        "sha": "d00f123",
                        "author": "release.bot",
                        "title": f"chore({service}): плановое обновление зависимостей {version}",
                        "files_changed": 2,
                    }
                ],
            }
        else:
            result = {"service": service, "version": version, "commits": data["commits"]}
        TOOL_CALLS.labels(server="git-release-mcp", tool="get_release_commits", status="success").inc()
        return json.dumps(result, ensure_ascii=False)
    finally:
        TOOL_LATENCY.labels(server="git-release-mcp", tool="get_release_commits").observe(
            time.perf_counter() - t0
        )


@mcp.tool(
    name="inspect_db_migrations",
    description="Проверить SQL-миграции релиза микросервиса (service, version) на деструктивные или блокирующие DDL-операции.",
)
def inspect_db_migrations(service: str, version: str) -> str:
    t0 = time.perf_counter()
    try:
        data = RELEASES.get((service, version))
        if not data:
            mig = {
                "has_migrations": False,
                "files": [],
                "destructive_ops": [],
                "uses_concurrently": True,
                "risk_level": "NONE",
            }
        else:
            mig = data["migrations"]
        TOOL_CALLS.labels(server="git-release-mcp", tool="inspect_db_migrations", status="success").inc()
        return json.dumps({"service": service, "version": version, **mig}, ensure_ascii=False)
    finally:
        TOOL_LATENCY.labels(server="git-release-mcp", tool="inspect_db_migrations").observe(
            time.perf_counter() - t0
        )


async def metrics_endpoint(request):
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


async def health_endpoint(request):
    return JSONResponse({"status": "ok", "mcp_server": "git-release-mcp"})


app = Starlette(
    routes=[
        Route("/metrics", metrics_endpoint),
        Route("/health", health_endpoint),
        Mount("/", app=mcp.sse_app()),
    ]
)
