#!/usr/bin/env python3
"""
Isogi Real-Time Fraud Radar showcase app (zero external dependencies).

Starts a live web dashboard at http://127.0.0.1:8090 that:
  1. Streams simulated ecommerce payments into Isogi (POST /v1/ingest with event_id)
  2. Immediately queries Isogi (POST /v1/features/online) and scores risk (ALLOW / REVIEW / BLOCK)
  3. Polls Prometheus metrics (GET /metrics) for live throughput, dedup, outbox lag, and cache hits
  4. Lets you click "Inject Fraud Burst" or "Replay Duplicate Batch" live in the browser
"""

import json
import os
import random
import threading
import time
import urllib.request
import uuid
from collections import deque
from datetime import datetime, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ISOGI_URL = os.environ.get("ISOGI_URL", "http://127.0.0.1:8080").rstrip("/")
FEATURE_VIEW = os.environ.get("FEATURE_VIEW", "user_fraud_1h")
PORT = int(os.environ.get("DEMO_PORT", "8090"))

USERS = [f"user_{i:03d}" for i in range(1, 25)]
MERCHANTS = [
    "acme_books",
    "fresh_grocer",
    "nord_coffee",
    "cloud_host",
    "metro_rail",
    "pixel_store",
    "lux_watches",
    "crypto_swap",
    "fast_giftcards",
    "travel_hub",
]
COUNTRIES = ["US", "US", "US", "GB", "CA", "DE", "IN"]

state_lock = threading.Lock()
paused = False
feed = deque(maxlen=60)
last_batch = deque(maxlen=8)
hot_users = {}
latest_metrics = {
    "accepted": 0,
    "deduped": 0,
    "dropped_late": 0,
    "online_requests": 0,
    "outbox_pending": 0,
    "cache_enabled": 0,
    "cache_hits": 0,
    "cache_misses": 0,
    "eps": 0.0,
    "last_online_ms": 0.0,
    "blocked_total": 0,
    "review_total": 0,
    "allow_total": 0,
    "status": "connecting",
}
_prev_accepted = (time.time(), 0)
_subscribers = []


def http_json(method, path, body=None, timeout=5.0):
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(
        f"{ISOGI_URL}{path}",
        data=data,
        method=method,
        headers={"Content-Type": "application/json"} if data is not None else {},
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def parse_prometheus(text):
    out = {}
    for line in text.splitlines():
        if not line or line.startswith("#") or "{" in line:
            continue
        parts = line.split()
        if len(parts) == 2:
            try:
                out[parts[0]] = float(parts[1])
            except ValueError:
                pass
    return out


def score_risk(features):
    cnt = features.get("txn_count_1h") or 0.0
    total = features.get("txn_sum_1h") or 0.0
    max_amt = features.get("txn_max_1h") or 0.0
    declined = features.get("declined_high_value_sum_1h") or 0.0
    merchants = features.get("distinct_merchants_1h") or 0.0

    score = 0
    reasons = []
    if cnt >= 6:
        score += 30
        reasons.append(f"high velocity ({int(cnt)} txns/1h)")
    if declined >= 200:
        score += 40
        reasons.append(f"declined spike (${declined:.0f})")
    if merchants >= 4:
        score += 25
        reasons.append(f"{int(merchants)} distinct merchants (HLL)")
    if max_amt >= 600:
        score += 20
        reasons.append(f"large txn (${max_amt:.0f})")
    if total >= 1500:
        score += 15
        reasons.append(f"high 1h spend (${total:.0f})")

    score = min(100, score)
    if score >= 65:
        verdict = "BLOCK"
    elif score >= 35:
        verdict = "REVIEW"
    else:
        verdict = "ALLOW"
    return score, verdict, reasons


def broadcast(payload):
    msg = f"data: {json.dumps(payload)}\n\n".encode("utf-8")
    with state_lock:
        dead = []
        for q in _subscribers:
            try:
                q.append(msg)
            except Exception:
                dead.append(q)
        for q in dead:
            _subscribers.remove(q)


def ingest_and_score(events, tag="stream"):
    global latest_metrics
    ing = http_json("POST", "/v1/ingest", {"events": events})
    unique_keys = list(dict.fromkeys(e["entity_key"] for e in events))
    t0 = time.perf_counter()
    online = http_json(
        "POST",
        "/v1/features/online",
        {"feature_view": FEATURE_VIEW, "entity_keys": unique_keys},
    )
    online_ms = (time.perf_counter() - t0) * 1000.0
    by_user = {r["entity_key"]: r["features"] for r in online["results"]}

    new_items = []
    for ev in events:
        uid = ev["entity_key"]
        feats = by_user.get(uid, {})
        score, verdict, reasons = score_risk(feats)
        item = {
            "event_id": ev["event_id"],
            "user_id": uid,
            "timestamp": ev["timestamp"],
            "amount": ev["values"]["amount"],
            "merchant_id": ev["attributes"]["merchant_id"],
            "status": ev["attributes"]["status"],
            "country": ev["attributes"]["country"],
            "tag": tag,
            "score": score,
            "verdict": verdict,
            "reasons": reasons,
            "features": feats,
            "deduped_batch": ing.get("deduped", 0),
            "online_ms": round(online_ms, 2),
        }
        new_items.append(item)

    with state_lock:
        latest_metrics["last_online_ms"] = round(online_ms, 2)
        for item in new_items:
            feed.appendleft(item)
            hot_users[item["user_id"]] = {
                "user_id": item["user_id"],
                "score": item["score"],
                "verdict": item["verdict"],
                "features": item["features"],
                "reasons": item["reasons"],
                "updated": item["timestamp"],
            }
            if tag != "replay":
                last_batch.append(
                    {
                        "event_id": item["event_id"],
                        "feature_view": FEATURE_VIEW,
                        "entity_key": item["user_id"],
                        "timestamp": item["timestamp"],
                        "values": {"amount": item["amount"]},
                        "attributes": {
                            "merchant_id": item["merchant_id"],
                            "status": item["status"],
                            "country": item["country"],
                        },
                    }
                )
            if item["verdict"] == "BLOCK":
                latest_metrics["blocked_total"] += 1
            elif item["verdict"] == "REVIEW":
                latest_metrics["review_total"] += 1
            else:
                latest_metrics["allow_total"] += 1

    broadcast(
        {
            "type": "events",
            "items": new_items,
            "ingest": ing,
            "online_ms": round(online_ms, 2),
        }
    )
    return ing, new_items


def make_normal_event():
    uid = random.choice(USERS)
    return {
        "event_id": f"evt-{uuid.uuid4().hex[:10]}",
        "feature_view": FEATURE_VIEW,
        "entity_key": uid,
        "timestamp": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "values": {"amount": round(random.uniform(8.0, 140.0), 2)},
        "attributes": {
            "merchant_id": random.choice(MERCHANTS[:6]),
            "status": "approved" if random.random() > 0.08 else "declined",
            "country": random.choice(COUNTRIES),
        },
    }


def make_fraud_burst():
    victim = random.choice(USERS[:6])
    now = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    merchants = ["lux_watches", "crypto_swap", "fast_giftcards", "pixel_store", "travel_hub"]
    burst = []
    for i in range(6):
        burst.append(
            {
                "event_id": f"atk-{uuid.uuid4().hex[:10]}",
                "feature_view": FEATURE_VIEW,
                "entity_key": victim,
                "timestamp": now,
                "values": {"amount": round(random.uniform(180.0, 890.0), 2)},
                "attributes": {
                    "merchant_id": merchants[i % len(merchants)],
                    "status": "declined" if i < 4 else "approved",
                    "country": "US" if i % 2 == 0 else "GB",
                },
            }
        )
    return burst


def simulator_loop():
    while True:
        with state_lock:
            is_paused = paused
        if not is_paused:
            try:
                batch = [make_normal_event() for _ in range(random.randint(1, 2))]
                ingest_and_score(batch, tag="stream")
                with state_lock:
                    latest_metrics["status"] = "live"
            except Exception as err:
                with state_lock:
                    latest_metrics["status"] = f"error: {err}"
        time.sleep(0.9)


def metrics_loop():
    global _prev_accepted
    while True:
        try:
            with urllib.request.urlopen(f"{ISOGI_URL}/metrics", timeout=3.0) as resp:
                text = resp.read().decode("utf-8")
            m = parse_prometheus(text)
            now = time.time()
            accepted = int(m.get("isogi_ingest_events_accepted_total", 0))
            prev_t, prev_a = _prev_accepted
            dt = max(now - prev_t, 0.001)
            eps = max(0.0, (accepted - prev_a) / dt)
            _prev_accepted = (now, accepted)

            with state_lock:
                latest_metrics.update(
                    {
                        "accepted": accepted,
                        "deduped": int(m.get("isogi_ingest_events_deduped_total", 0)),
                        "dropped_late": int(m.get("isogi_ingest_events_dropped_late_total", 0)),
                        "online_requests": int(m.get("isogi_online_requests_total", 0)),
                        "outbox_pending": int(m.get("isogi_offline_outbox_pending", 0)),
                        "cache_enabled": int(m.get("isogi_read_cache_enabled", 0)),
                        "cache_hits": int(m.get("isogi_read_cache_hits_total", 0)),
                        "cache_misses": int(m.get("isogi_read_cache_misses_total", 0)),
                        "eps": round(eps, 1),
                    }
                )
                snap = dict(latest_metrics)
                users_snap = sorted(
                    hot_users.values(), key=lambda u: u["score"], reverse=True
                )[:8]
            broadcast({"type": "metrics", "metrics": snap, "users": users_snap})
        except Exception as err:
            with state_lock:
                latest_metrics["status"] = f"offline: {err}"
        time.sleep(1.0)


HTML_PAGE = r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>Isogi — Real-Time Fraud Radar</title>
<style>
  :root {
    --bg: #0b0e14; --panel: #131823; --border: #232c3d;
    --text: #e6edf6; --muted: #8b9bb4; --accent: #38bdf8;
    --ok: #22c55e; --warn: #f59e0b; --bad: #ef4444;
  }
  * { box-sizing: border-box; }
  body { margin: 0; font-family: ui-sans-serif, system-ui, -apple-system, sans-serif; background: var(--bg); color: var(--text); }
  header { display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 12px; padding: 18px 24px; border-bottom: 1px solid var(--border); background: #0e131d; }
  .brand { display: flex; align-items: center; gap: 12px; }
  .dot { width: 10px; height: 10px; border-radius: 50%; background: var(--ok); box-shadow: 0 0 10px var(--ok); }
  .brand h1 { font-size: 18px; margin: 0; letter-spacing: 0.2px; }
  .brand p { font-size: 12px; margin: 2px 0 0; color: var(--muted); }
  .controls { display: flex; gap: 8px; flex-wrap: wrap; }
  button { cursor: pointer; border: 1px solid var(--border); background: var(--panel); color: var(--text); padding: 8px 14px; border-radius: 8px; font-weight: 600; font-size: 13px; }
  button:hover { border-color: var(--accent); }
  button.danger { background: rgba(239,68,68,.16); border-color: rgba(239,68,68,.55); color: #fecaca; }
  button.replay { background: rgba(56,189,248,.14); border-color: rgba(56,189,248,.5); color: #bae6fd; }
  main { padding: 20px 24px; max-width: 1400px; margin: 0 auto; }
  .kpis { display: grid; grid-template-columns: repeat(auto-fit, minmax(160px, 1fr)); gap: 12px; margin-bottom: 18px; }
  .kpi { background: var(--panel); border: 1px solid var(--border); border-radius: 10px; padding: 14px; }
  .kpi .label { font-size: 11px; color: var(--muted); text-transform: uppercase; letter-spacing: .06em; }
  .kpi .val { font-size: 24px; font-weight: 700; margin-top: 6px; font-variant-numeric: tabular-nums; }
  .grid { display: grid; grid-template-columns: 1.55fr 1fr; gap: 16px; }
  @media (max-width: 980px) { .grid { grid-template-columns: 1fr; } }
  .panel { background: var(--panel); border: 1px solid var(--border); border-radius: 10px; overflow: hidden; }
  .panel h2 { font-size: 13px; text-transform: uppercase; letter-spacing: .06em; color: var(--muted); margin: 0; padding: 12px 16px; border-bottom: 1px solid var(--border); }
  table { width: 100%; border-collapse: collapse; font-size: 13px; }
  th, td { text-align: left; padding: 9px 12px; border-bottom: 1px solid #1b2333; white-space: nowrap; }
  th { color: var(--muted); font-size: 11px; font-weight: 600; text-transform: uppercase; }
  tr.row-new { animation: flash .55s ease; }
  @keyframes flash { from { background: rgba(56,189,248,.16); } to { background: transparent; } }
  .badge { display: inline-block; padding: 2px 8px; border-radius: 999px; font-size: 11px; font-weight: 700; }
  .ALLOW { background: rgba(34,197,94,.16); color: #86efac; }
  .REVIEW { background: rgba(245,158,11,.18); color: #fde68a; }
  .BLOCK { background: rgba(239,68,68,.2); color: #fca5a5; }
  .tag-replay { color: var(--accent); font-weight: 600; font-size: 11px; margin-left: 6px; }
  .tag-attack { color: #fca5a5; font-weight: 600; font-size: 11px; margin-left: 6px; }
  .user-card { padding: 12px 16px; border-bottom: 1px solid #1b2333; }
  .user-top { display: flex; justify-content: space-between; align-items: center; margin-bottom: 6px; }
  .feats { display: grid; grid-template-columns: repeat(3, 1fr); gap: 6px; font-size: 11px; color: var(--muted); }
  .feats b { color: var(--text); font-variant-numeric: tabular-nums; }
  .reasons { font-size: 11px; color: #fca5a5; margin-top: 5px; }
  #toast { font-size: 12px; color: var(--accent); min-height: 16px; margin-bottom: 10px; }
</style>
</head>
<body>
<header>
  <div class="brand">
    <span class="dot" id="liveDot"></span>
    <div>
      <h1>Isogi — Real-Time Fraud Radar</h1>
      <p>Single Rust binary + Postgres + DuckDB/ClickHouse • live rolling 1h windows, HLL distincts &amp; idempotent event_id dedup</p>
    </div>
  </div>
  <div class="controls">
    <button class="danger" onclick="act('inject_fraud')">Inject Fraud Burst</button>
    <button class="replay" onclick="act('replay_duplicates')">Replay Duplicate Batch</button>
    <button onclick="act('toggle_pause')" id="pauseBtn">Pause</button>
  </div>
</header>
<main>
  <div id="toast"></div>
  <section class="kpis">
    <div class="kpi"><div class="label">Accepted Events</div><div class="val" id="kAccepted">0</div></div>
    <div class="kpi"><div class="label">Deduped Retries</div><div class="val" id="kDeduped" style="color:var(--accent)">0</div></div>
    <div class="kpi"><div class="label">Online Latency</div><div class="val" id="kLatency">0 ms</div></div>
    <div class="kpi"><div class="label">Outbox Lag</div><div class="val" id="kOutbox">0</div></div>
    <div class="kpi"><div class="label">Read Cache Hit %</div><div class="val" id="kCache">off</div></div>
    <div class="kpi"><div class="label">Blocked / Review</div><div class="val" id="kVerdicts">0 / 0</div></div>
  </section>
  <section class="grid">
    <div class="panel">
      <h2>Live Scored Transactions</h2>
      <table>
        <thead><tr><th>User</th><th>Amt</th><th>Merchant</th><th>Status</th><th>1h Cnt / HLL</th><th>Score</th><th>Verdict</th></tr></thead>
        <tbody id="feedBody"></tbody>
      </table>
    </div>
    <div class="panel">
      <h2>Highest-Risk Entities (1h Rolling Vector)</h2>
      <div id="usersBody"></div>
    </div>
  </section>
</main>
<script>
const $ = id => document.getElementById(id);
function rowHtml(it) {
  const f = it.features || {};
  const tag = it.tag === 'replay' ? '<span class="tag-replay">REPLAY</span>' : (it.tag === 'attack' ? '<span class="tag-attack">BURST</span>' : '');
  return `<tr class="row-new">
    <td>${it.user_id}${tag}</td>
    <td>$${Number(it.amount).toFixed(2)}</td>
    <td>${it.merchant_id}</td>
    <td>${it.status}</td>
    <td>${f.txn_count_1h ?? '-'} / ${f.distinct_merchants_1h ?? '-'}</td>
    <td>${it.score}</td>
    <td><span class="badge ${it.verdict}">${it.verdict}</span></td>
  </tr>`;
}
function renderUsers(users) {
  $('usersBody').innerHTML = (users || []).map(u => {
    const f = u.features || {};
    const rs = (u.reasons || []).join(' • ');
    return `<div class="user-card">
      <div class="user-top"><strong>${u.user_id}</strong><span class="badge ${u.verdict}">${u.verdict} (${u.score})</span></div>
      <div class="feats">
        <div>cnt 1h: <b>${f.txn_count_1h ?? 0}</b></div>
        <div>sum 1h: <b>$${(f.txn_sum_1h ?? 0).toFixed(0)}</b></div>
        <div>max 1h: <b>$${(f.txn_max_1h ?? 0).toFixed(0)}</b></div>
        <div>decl ≥100: <b>$${(f.declined_high_value_sum_1h ?? 0).toFixed(0)}</b></div>
        <div>merch HLL: <b>${f.distinct_merchants_1h ?? 0}</b></div>
        <div>avg 1h: <b>$${(f.txn_avg_1h ?? 0).toFixed(0)}</b></div>
      </div>
      ${rs ? `<div class="reasons">${rs}</div>` : ''}
    </div>`;
  }).join('');
}
function renderMetrics(m) {
  $('kAccepted').textContent = m.accepted;
  $('kDeduped').textContent = m.deduped;
  $('kLatency').textContent = `${m.last_online_ms.toFixed(2)} ms`;
  $('kOutbox').textContent = m.outbox_pending;
  if (m.cache_enabled) {
    const tot = m.cache_hits + m.cache_misses;
    $('kCache').textContent = tot ? `${((m.cache_hits / tot) * 100).toFixed(0)}%` : '0%';
  } else {
    $('kCache').textContent = 'PG only';
  }
  $('kVerdicts').textContent = `${m.blocked_total} / ${m.review_total}`;
  const dot = $('liveDot');
  dot.style.background = m.status === 'live' ? 'var(--ok)' : 'var(--bad)';
  dot.style.boxShadow = `0 0 10px ${m.status === 'live' ? 'var(--ok)' : 'var(--bad)'}`;
}
async function act(action) {
  const res = await fetch('/api/control', { method: 'POST', headers: {'content-type':'application/json'}, body: JSON.stringify({action}) });
  const data = await res.json();
  $('toast').textContent = data.message || '';
  if (action === 'toggle_pause') $('pauseBtn').textContent = data.paused ? 'Resume' : 'Pause';
}
fetch('/api/snapshot').then(r => r.json()).then(s => {
  $('feedBody').innerHTML = (s.feed || []).map(rowHtml).join('');
  renderMetrics(s.metrics);
  renderUsers(s.users);
});
const es = new EventSource('/events');
es.onmessage = e => {
  const msg = JSON.parse(e.data);
  if (msg.type === 'events') {
    const tbody = $('feedBody');
    tbody.insertAdjacentHTML('afterbegin', msg.items.map(rowHtml).join(''));
    while (tbody.children.length > 40) tbody.removeChild(tbody.lastChild);
  } else if (msg.type === 'metrics') {
    renderMetrics(msg.metrics);
    renderUsers(msg.users);
  }
};
</script>
</body>
</html>
"""


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        return

    def _send_json(self, code, payload):
        raw = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        if self.path == "/":
            raw = HTML_PAGE.encode("utf-8")
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
        elif self.path == "/api/snapshot":
            with state_lock:
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "feed": list(feed),
                        "metrics": dict(latest_metrics),
                        "users": sorted(
                            hot_users.values(), key=lambda u: u["score"], reverse=True
                        )[:8],
                        "paused": paused,
                    },
                )
        elif self.path == "/events":
            q = deque(maxlen=50)
            with state_lock:
                _subscribers.append(q)
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            self.end_headers()
            try:
                while True:
                    while q:
                        self.wfile.write(q.popleft())
                        self.wfile.flush()
                    time.sleep(0.15)
            except Exception:
                pass
            finally:
                with state_lock:
                    if q in _subscribers:
                        _subscribers.remove(q)
        else:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "not found"})

    def do_POST(self):
        global paused
        if self.path != "/api/control":
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "not found"})
            return
        length = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(length).decode("utf-8") or "{}")
        action = body.get("action")
        try:
            if action == "toggle_pause":
                with state_lock:
                    paused = not paused
                    cur = paused
                self._send_json(HTTPStatus.OK, {"paused": cur, "message": "Paused stream" if cur else "Resumed stream"})
            elif action == "inject_fraud":
                burst = make_fraud_burst()
                ing, items = ingest_and_score(burst, tag="attack")
                victim = burst[0]["entity_key"]
                self._send_json(
                    HTTPStatus.OK,
                    {"message": f"Injected 6-event fraud burst on {victim} (accepted={ing['accepted']}, verdict={items[-1]['verdict']})"},
                )
            elif action == "replay_duplicates":
                with state_lock:
                    replay = list(last_batch)
                if not replay:
                    self._send_json(HTTPStatus.OK, {"message": "No events yet to replay"})
                    return
                ing, _ = ingest_and_score(replay, tag="replay")
                self._send_json(
                    HTTPStatus.OK,
                    {"message": f"Replayed {len(replay)} events -> accepted={ing['accepted']}, deduped={ing['deduped']} (zero double-counting!)"},
                )
            else:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"unknown action '{action}'"})
        except Exception as err:
            self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(err)})


def main():
    threading.Thread(target=simulator_loop, daemon=True).start()
    threading.Thread(target=metrics_loop, daemon=True).start()
    server = ThreadingHTTPServer(("127.0.0.1", PORT), Handler)
    print(f"Isogi Fraud Radar listening on http://127.0.0.1:{PORT} (target: {ISOGI_URL})")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nstopping Fraud Radar")


if __name__ == "__main__":
    main()
