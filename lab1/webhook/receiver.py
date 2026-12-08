import html
import json
from collections import deque
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer

EVENTS = deque(maxlen=50)


class AlertWebhookHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length).decode("utf-8", errors="replace")
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError:
            payload = {"raw": raw}

        received_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        alerts = payload.get("alerts", [])
        for item in alerts:
            entry = {
                "received_at": received_at,
                "status": item.get("status", payload.get("status", "unknown")).upper(),
                "alertname": item.get("labels", {}).get("alertname", "UnknownAlert"),
                "severity": item.get("labels", {}).get("severity", "info"),
                "summary": item.get("annotations", {}).get("summary", ""),
                "description": item.get("annotations", {}).get("description", ""),
            }
            EVENTS.appendleft(entry)
            print(
                f"[{received_at}] [{entry['status']}] {entry['alertname']} "
                f"({entry['severity']}): {entry['summary']} — {entry['description']}",
                flush=True,
            )

        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(b'{"ok": true}')

    def do_GET(self):
        rows = []
        for ev in EVENTS:
            badge_color = "#ef4444" if ev["status"] == "FIRING" else "#22c55e"
            rows.append(
                f"""<tr>
                  <td>{html.escape(ev['received_at'])}</td>
                  <td><span style="background:{badge_color};color:#fff;padding:3px 8px;border-radius:6px;font-weight:700;font-size:12px;">{html.escape(ev['status'])}</span></td>
                  <td><b>{html.escape(ev['alertname'])}</b></td>
                  <td>{html.escape(ev['severity'])}</td>
                  <td>{html.escape(ev['summary'])}<br/><span style="color:#94a3b8;font-size:12px;">{html.escape(ev['description'])}</span></td>
                </tr>"""
            )
        body_rows = "\n".join(rows) if rows else '<tr><td colspan="5" style="text-align:center;color:#64748b;padding:24px;">Пока нет входящих алертов от Alertmanager</td></tr>'

        page = f"""<!DOCTYPE html>
<html lang="ru">
<head>
  <meta charset="UTF-8" />
  <meta http-equiv="refresh" content="5" />
  <title>Alertmanager Webhook Receiver</title>
  <style>
    body {{ margin: 0; padding: 32px; background: #0f172a; color: #e2e8f0; font-family: -apple-system, BlinkMacSystemFont, sans-serif; }}
    .wrap {{ max-width: 960px; margin: 0 auto; background: #1e293b; border-radius: 14px; padding: 24px; border: 1px solid #334155; }}
    h1 {{ margin: 0 0 6px; font-size: 22px; }}
    p {{ margin: 0 0 18px; color: #94a3b8; font-size: 13px; }}
    table {{ width: 100%; border-collapse: collapse; font-size: 14px; }}
    th, td {{ text-align: left; padding: 10px 12px; border-bottom: 1px solid #334155; }}
    th {{ color: #94a3b8; font-size: 12px; text-transform: uppercase; }}
  </style>
</head>
<body>
  <div class="wrap">
    <h1>Webhook-получатель алертов (:5050)</h1>
    <p>Страница обновляется автоматически каждые 5 секунд. Всего получено событий: {len(EVENTS)}</p>
    <table>
      <thead>
        <tr><th>Время</th><th>Статус</th><th>Алерт</th><th>Уровень</th><th>Описание</th></tr>
      </thead>
      <tbody>{body_rows}</tbody>
    </table>
  </div>
</body>
</html>"""
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.end_headers()
        self.wfile.write(page.encode("utf-8"))

    def log_message(self, fmt, *args):
        return


if __name__ == "__main__":
    print("Webhook receiver listening on 0.0.0.0:5050 ...", flush=True)
    HTTPServer(("0.0.0.0", 5050), AlertWebhookHandler).serve_forever()
