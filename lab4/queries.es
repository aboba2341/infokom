# === Часть 1. Проверка статуса одноузлового кластера ===
GET _cluster/health

# === Часть 2. Поисковые запросы и агрегация по логам ===

# 1) Полнотекстовый поиск по полю message (тип text)
GET platform-logs/_search
{
  "query": {
    "match": {
      "message": "таймаут эквайринга шлюза"
    }
  }
}

# 2) Строгий фильтр по level = ERROR и временному диапазону (последний час)
GET platform-logs/_search
{
  "query": {
    "bool": {
      "filter": [
        { "term": { "level": "ERROR" } },
        { "range": { "timestamp": { "gte": "now-1h", "lte": "now" } } }
      ]
    }
  }
}

# 3) Точный поиск цепочки событий по конкретному trace_id
GET platform-logs/_search
{
  "query": {
    "term": {
      "trace_id": "trace-err-9f81c42a"
    }
  }
}

# 4) Агрегация: количество логов по уровням (level) и сервисам (service)
GET platform-logs/_search
{
  "size": 0,
  "aggs": {
    "by_level": {
      "terms": { "field": "level" }
    },
    "by_service": {
      "terms": { "field": "service" }
    }
  }
}

# === Часть 3. Проверка ILM-политики и индексов после rollover ===
GET _ilm/policy/platform-logs-ilm

GET _cat/indices/platform-logs-*?v&s=index
