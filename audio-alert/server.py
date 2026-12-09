from flask import Flask, request, jsonify, Response, send_from_directory
from threading import Condition
import json

app = Flask(__name__)
condition = Condition()
events = []
next_id = 0

@app.get("/")
def home():
    return send_from_directory("/app", "index.html")

@app.post("/webhook")
def webhook():
    global next_id
    data = request.get_json(silent=True) or {}
    alerts = data.get("alerts", [])

    with condition:
        for alert in alerts:
            next_id += 1
            events.append({
                "id": next_id,
                "status": alert.get("status", data.get("status", "unknown")),
                "name": alert.get("labels", {}).get("alertname", "Alert"),
                "severity": alert.get("labels", {}).get("severity", "warning")
            })
        del events[:-100]
        condition.notify_all()

    return jsonify({"received": len(alerts)})

@app.get("/events")
def stream():
    def generate():
        last_id = 0
        while True:
            with condition:
                condition.wait_for(
                    lambda: any(e["id"] > last_id for e in events),
                    timeout=20
                )
                new_events = [e for e in events if e["id"] > last_id]
            for event in new_events:
                last_id = event["id"]
                yield f"data: {json.dumps(event)}\n\n"
            if not new_events:
                yield ": keepalive\n\n"

    return Response(generate(), mimetype="text/event-stream")

@app.get("/health")
def health():
    return jsonify({"status": "ok"})

app.run(host="0.0.0.0", port=5000)
