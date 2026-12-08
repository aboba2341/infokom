import json
import time
import urllib.request
from datetime import datetime, timedelta, timezone

ES_URL = "http://elasticsearch:9200"
KIBANA_URL = "http://kibana:5601"


def request_json(method: str, url: str, payload=None, extra_headers=None, raw_body: bytes | None = None):
    headers = {"Content-Type": "application/json"}
    if extra_headers:
        headers.update(extra_headers)
    data = raw_body if raw_body is not None else (json.dumps(payload).encode("utf-8") if payload is not None else None)
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=15) as resp:
        body = resp.read().decode("utf-8")
        return json.loads(body) if body else {}


def wait_for(url: str, name: str):
    for _ in range(60):
        try:
            with urllib.request.urlopen(url, timeout=5) as r:
                if r.status < 400:
                    print(f"{name} is reachable.", flush=True)
                    return
        except Exception:
            pass
        time.sleep(2)
    raise RuntimeError(f"Timed out waiting for {name}")


def generate_logs():
    now = datetime.now(timezone.utc)
    templates = [
        ("INFO", "auth-gateway", "Успешная проверка JWT токена пользователя user_id=4812", "tr-auth-1001"),
        ("INFO", "order-router", "Создана заявка на доставку заказа #90411 в складской контур", "tr-ord-1002"),
        ("WARN", "payment-engine", "Повышенная задержка ответа эквайринга (1420 ms), выполнен retry #1", "tr-pay-1003"),
        ("ERROR", "payment-engine", "Таймаут соединения с банком-эмитентом при списании средств", "trace-err-9f81c42a"),
        ("ERROR", "payment-engine", "Отмена транзакции из-за ошибки таймаута шлюза оплаты", "trace-err-9f81c42a"),
        ("INFO", "search-indexer", "Обновлён поисковый документ карточки товара SKU-77210", "tr-srch-1004"),
        ("WARN", "auth-gateway", "Превышен порог неудачных попыток входа с IP 10.24.8.19 (rate limit)", "tr-auth-1005"),
        ("ERROR", "order-router", "Сбой сериализации ответа от сервиса остатков: поле warehouse_id пустое", "tr-ord-1006"),
        ("INFO", "order-router", "Статус заказа #90411 переведён в ASSEMBLED", "tr-ord-1002"),
        ("INFO", "payment-engine", "Платёж по заказу #90415 успешно подтверждён", "tr-pay-1007"),
        ("WARN", "search-indexer", "Очередь индексации каталога выросла до 850 элементов", "tr-srch-1008"),
        ("ERROR", "auth-gateway", "Недоступен кэш сессий Redis: ошибка подключения к узлу redis-cache:6379", "tr-auth-1009"),
        ("INFO", "auth-gateway", "Обновлён refresh-токен сессии мобильного клиента", "tr-auth-1010"),
        ("INFO", "payment-engine", "Сформирован кассовый чек ОФД для заказа #90415", "tr-pay-1007"),
        ("WARN", "order-router", "Курьерский слот на 18:00 заполнен на 95%, переключение на резервный интервал", "tr-ord-1011"),
    ]
    entries = []
    for i in range(45):
        lvl, svc, msg, tid = templates[i % len(templates)]
        ts = (now - timedelta(minutes=12) + timedelta(seconds=i * 14)).isoformat()
        entries.append(
            {
                "timestamp": ts,
                "level": lvl,
                "service": svc,
                "message": f"{msg} [seq={i + 1}]",
                "trace_id": tid if tid == "trace-err-9f81c42a" and i < 15 else f"{tid}-{i // 15}",
            }
        )
    return entries


def bulk_upload(alias: str, docs: list[dict]):
    lines = []
    for doc in docs:
        lines.append(json.dumps({"index": {"_index": alias}}, ensure_ascii=False))
        lines.append(json.dumps(doc, ensure_ascii=False))
    ndjson = ("\n".join(lines) + "\n").encode("utf-8")
    request_json(
        "POST",
        f"{ES_URL}/_bulk?refresh=true",
        raw_body=ndjson,
        extra_headers={"Content-Type": "application/x-ndjson"},
    )


def main():
    wait_for(f"{ES_URL}/_cluster/health", "Elasticsearch")

    # Fast ILM poll interval for demo purposes
    request_json(
        "PUT",
        f"{ES_URL}/_cluster/settings",
        {"persistent": {"indices.lifecycle.poll_interval": "5s"}},
    )

    # 1. Create ILM Policy (rollover at 25 docs or 10mb or 1d; delete after 2d)
    request_json(
        "PUT",
        f"{ES_URL}/_ilm/policy/platform-logs-ilm",
        {
            "policy": {
                "phases": {
                    "hot": {
                        "min_age": "0ms",
                        "actions": {
                            "rollover": {
                                "max_docs": 25,
                                "max_primary_shard_size": "10mb",
                                "max_age": "1d",
                            }
                        },
                    },
                    "delete": {
                        "min_age": "2d",
                        "actions": {"delete": {}},
                    },
                }
            }
        },
    )
    print("ILM policy platform-logs-ilm created.", flush=True)

    # 2. Create Index Template with explicit mapping + ILM binding
    request_json(
        "PUT",
        f"{ES_URL}/_index_template/platform-logs-template",
        {
            "index_patterns": ["platform-logs-*"],
            "template": {
                "settings": {
                    "number_of_shards": 1,
                    "number_of_replicas": 1,
                    "index.lifecycle.name": "platform-logs-ilm",
                    "index.lifecycle.rollover_alias": "platform-logs",
                },
                "mappings": {
                    "properties": {
                        "timestamp": {"type": "date"},
                        "level": {"type": "keyword"},
                        "service": {"type": "keyword"},
                        "message": {"type": "text"},
                        "trace_id": {"type": "keyword"},
                    }
                },
            },
        },
    )
    print("Index template platform-logs-template created.", flush=True)

    # 3. Bootstrap first index platform-logs-000001 if not present
    existing = request_json("GET", f"{ES_URL}/_cat/indices/platform-logs-*?format=json")
    if not existing:
        request_json(
            "PUT",
            f"{ES_URL}/platform-logs-000001",
            {"aliases": {"platform-logs": {"is_write_index": True}}},
        )
        all_logs = generate_logs()
        with open("/bootstrap/generated_logs_sample.json", "w", encoding="utf-8") as f:
            json.dump(all_logs, f, ensure_ascii=False, indent=2)

        # Upload first 30 logs via write alias -> triggers eligibility for rollover (30 >= 25)
        bulk_upload("platform-logs", all_logs[:30])
        print("Uploaded batch 1 (30 logs) to alias platform-logs.", flush=True)

        # Execute rollover on alias -> creates platform-logs-000002
        roll = request_json("POST", f"{ES_URL}/platform-logs/_rollover")
        print(f"Rollover result: {roll}", flush=True)

        # Upload remaining 15 logs via write alias -> lands in platform-logs-000002
        bulk_upload("platform-logs", all_logs[30:])
        print("Uploaded batch 2 (15 logs) to rolled-over alias platform-logs.", flush=True)

    # 4. Pre-configure Kibana Data View so Discover & Visualize work immediately
    wait_for(f"{KIBANA_URL}/api/status", "Kibana")
    for _ in range(20):
        try:
            request_json(
                "POST",
                f"{KIBANA_URL}/api/data_views/data_view",
                {
                    "data_view": {
                        "id": "platform-logs-dv",
                        "title": "platform-logs-*",
                        "name": "Platform Application Logs",
                        "timeFieldName": "timestamp",
                    },
                    "override": True,
                },
                extra_headers={"kbn-xsrf": "true"},
            )
            print("Kibana Data View platform-logs-* configured.", flush=True)
            break
        except Exception as exc:
            print(f"Waiting for Kibana Data Views API: {exc}", flush=True)
            time.sleep(3)


if __name__ == "__main__":
    main()
