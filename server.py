#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
ESP32-S3 Akilli Emniyet Kemeri - Uzak Sunucu ve Canli Izleme Paneli
Harici pip paketi gerektirmez (saf Python standart kutuphanesi: http.server + sqlite3).
Render, Railway, Fly.io veya herhangi bir VPS uzerinde dogrudan calisir.

Ortam Degiskenleri (Opsiyonel):
  PORT        : Dinlenecek port (bulut platformlari otomatik atar, varsayilan: 5000)
  API_KEY     : ESP32'nin X-API-Key basliginda gonderecegi anahtar
  DB_PATH     : SQLite veritabani dosya yolu (varsayilan: telemetry.db)
  STALE_SEC   : Cihaz kac saniye veri gondermezse CEVRIMDISI gorunsun (varsayilan: 18)

Endpoint'ler:
  GET  /              : Canli Izleme Paneli (mobil uyumlu sade acik tema)
  GET  /health        : Bulut platformu saglik kontrolu (HTTP 200)
  GET  /api/latest    : Panelin kullandigi son durum, gecmis ve grafik verisi
  GET  /api/export    : Olay gecmisini JSON olarak indir
  POST /api/telemetry : ESP32-S3'ten gelen telemetri verisini alir ve kaydeder
  POST /api/clear     : Olay gecmisini temizler (X-API-Key gerekir)
"""

import json
import os
import sqlite3
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT = int(os.environ.get("PORT", "5000"))
API_KEY = os.environ.get("API_KEY", "ESP32S3-SECRET-KEY-2026")
DB_PATH = os.environ.get("DB_PATH", "telemetry.db")
STALE_SEC = int(os.environ.get("STALE_SEC", "18"))
MAX_CHART_POINTS = 60
MAX_HISTORY_ROWS = 500

db_lock = threading.Lock()
last_seen_epoch = 0.0

DEFAULT_LATEST = {
    "device_id": "Bekleniyor...",
    "vehicle_plate": "-",
    "status_code": "UNKNOWN",
    "status_label": "ESP32-S3 Bağlantısı Bekleniyor",
    "is_cheat": False,
    "is_fastened": False,
    "distance_cm": 0.0,
    "thresholds": {"cheat_max_cm": 10.0, "normal_max_cm": 35.0},
    "cheat_alert_count": 0,
    "unfastened_alert_count": 0,
    "trigger": "-",
    "is_instant_event": False,
    "rssi_dbm": 0,
    "uptime_sec": 0,
    "updated_at": "-",
    "received_epoch": 0.0,
}

latest_telemetry = dict(DEFAULT_LATEST)
recent_points = []


def init_db():
    with db_lock:
        conn = sqlite3.connect(DB_PATH)
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS telemetry_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                received_at TEXT NOT NULL,
                received_epoch REAL NOT NULL,
                device_id TEXT,
                vehicle_plate TEXT,
                status_code TEXT,
                status_label TEXT,
                distance_cm REAL,
                cheat_alert_count INTEGER,
                unfastened_alert_count INTEGER,
                rssi_dbm INTEGER,
                uptime_sec INTEGER,
                trigger_reason TEXT,
                is_instant_event INTEGER,
                raw_json TEXT
            )
            """
        )
        conn.commit()
        row = conn.execute(
            "SELECT raw_json, received_at, received_epoch FROM telemetry_events ORDER BY id DESC LIMIT 1"
        ).fetchone()
        if row:
            try:
                loaded = json.loads(row[0])
                loaded["updated_at"] = row[1]
                loaded["received_epoch"] = row[2]
                latest_telemetry.update(loaded)
                global last_seen_epoch
                last_seen_epoch = float(row[2])
            except Exception:
                pass
        rows = conn.execute(
            """
            SELECT received_at, distance_cm, status_code
            FROM telemetry_events
            ORDER BY id DESC LIMIT ?
            """,
            (MAX_CHART_POINTS,),
        ).fetchall()
        for r in reversed(rows):
            recent_points.append({"t": r[0][-8:], "d": r[1], "s": r[2]})
        conn.close()


def save_event(data, received_at_str, epoch_ts):
    with db_lock:
        conn = sqlite3.connect(DB_PATH)
        conn.execute(
            """
            INSERT INTO telemetry_events (
                received_at, received_epoch, device_id, vehicle_plate,
                status_code, status_label, distance_cm,
                cheat_alert_count, unfastened_alert_count,
                rssi_dbm, uptime_sec, trigger_reason, is_instant_event, raw_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                received_at_str,
                epoch_ts,
                str(data.get("device_id", "")),
                str(data.get("vehicle_plate", "")),
                str(data.get("status_code", "UNKNOWN")),
                str(data.get("status_label", "")),
                float(data.get("distance_cm", 0.0)),
                int(data.get("cheat_alert_count", 0)),
                int(data.get("unfastened_alert_count", 0)),
                int(data.get("rssi_dbm", 0)),
                int(data.get("uptime_sec", 0)),
                str(data.get("trigger", "")),
                1 if data.get("is_instant_event") else 0,
                json.dumps(data, ensure_ascii=False),
            ),
        )
        conn.execute(
            """
            DELETE FROM telemetry_events
            WHERE id NOT IN (
                SELECT id FROM telemetry_events ORDER BY id DESC LIMIT ?
            )
            """,
            (MAX_HISTORY_ROWS,),
        )
        conn.commit()
        conn.close()


def fetch_history(filter_mode="events", limit=30):
    with db_lock:
        conn = sqlite3.connect(DB_PATH)
        if filter_mode == "cheat":
            query = """
                SELECT received_at, vehicle_plate, status_code, status_label,
                       distance_cm, trigger_reason, is_instant_event
                FROM telemetry_events
                WHERE status_code = 'CHEAT'
                ORDER BY id DESC LIMIT ?
            """
        elif filter_mode == "all":
            query = """
                SELECT received_at, vehicle_plate, status_code, status_label,
                       distance_cm, trigger_reason, is_instant_event
                FROM telemetry_events
                ORDER BY id DESC LIMIT ?
            """
        else:
            query = """
                SELECT received_at, vehicle_plate, status_code, status_label,
                       distance_cm, trigger_reason, is_instant_event
                FROM telemetry_events
                WHERE is_instant_event = 1 OR trigger_reason = 'STATE_CHANGED'
                ORDER BY id DESC LIMIT ?
            """
        rows = conn.execute(query, (limit,)).fetchall()
        conn.close()
    return [
        {
            "updated_at": r[0],
            "vehicle_plate": r[1],
            "status_code": r[2],
            "status_label": r[3],
            "distance_cm": r[4],
            "trigger": r[5],
            "is_instant_event": bool(r[6]),
        }
        for r in rows
    ]


DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="tr">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Akıllı Emniyet Kemeri — İzleme Paneli</title>
  <style>
    :root {
      --bg: #f6f7f9;
      --panel: #ffffff;
      --panel-2: #f9fafb;
      --border: #e5e7eb;
      --text: #111827;
      --muted: #6b7280;
      --green: #15803d;
      --green-soft: #ecfdf5;
      --green-bar: #34d399;
      --red: #b91c1c;
      --red-soft: #fef2f2;
      --red-bar: #f87171;
      --amber: #b45309;
      --amber-soft: #fffbeb;
      --amber-bar: #fbbf24;
      --accent: #3b82f6;
      --shadow: 0 1px 2px rgba(15, 23, 42, 0.05);
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Inter, system-ui, sans-serif;
      background: var(--bg);
      color: var(--text);
      padding: 24px 18px;
      line-height: 1.5;
      -webkit-font-smoothing: antialiased;
    }
    .wrap { max-width: 920px; margin: 0 auto; }
    header {
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: center;
      gap: 12px;
      margin-bottom: 20px;
      padding-bottom: 16px;
      border-bottom: 1px solid var(--border);
    }
    h1 { margin: 0; font-size: 1.2rem; font-weight: 700; letter-spacing: -0.01em; }
    .sub { color: var(--muted); font-size: 0.84rem; margin-top: 2px; }
    .pill {
      display: inline-flex;
      align-items: center;
      gap: 7px;
      padding: 5px 12px;
      border-radius: 999px;
      font-size: 0.78rem;
      font-weight: 600;
      border: 1px solid var(--border);
      background: var(--panel);
      color: var(--muted);
    }
    .dot { width: 8px; height: 8px; border-radius: 50%; background: #9ca3af; }
    .pill.online { background: var(--green-soft); border-color: #bbf7d0; color: var(--green); }
    .pill.online .dot { background: #22c55e; }
    .pill.offline { background: #f3f4f6; border-color: var(--border); color: var(--muted); }
    .banner {
      padding: 16px 18px;
      border-radius: 12px;
      text-align: center;
      font-size: 1.08rem;
      font-weight: 700;
      margin-bottom: 18px;
      border: 1px solid var(--border);
      background: var(--panel);
      color: #374151;
      box-shadow: var(--shadow);
      transition: background 0.25s, border-color 0.25s, color 0.25s;
    }
    .banner.NORMAL { background: var(--green-soft); border-color: #a7f3d0; color: var(--green); }
    .banner.CHEAT { background: var(--red-soft); border-color: #fecaca; color: var(--red); animation: softPulse 1.6s ease-in-out infinite; }
    .banner.UNFASTENED { background: var(--amber-soft); border-color: #fde68a; color: var(--amber); }
    .banner.SENSOR_ERROR, .banner.UNKNOWN { background: var(--panel); border-color: var(--border); color: #475569; }
    @keyframes softPulse { 0%,100%{opacity:1;} 50%{opacity:.82;} }

    .grid {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
      gap: 14px;
      margin-bottom: 16px;
    }
    .card {
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 18px;
      box-shadow: var(--shadow);
    }
    .label { color: var(--muted); font-size: 0.8rem; font-weight: 500; margin-bottom: 6px; }
    .value { font-size: 1.95rem; font-weight: 700; letter-spacing: -0.02em; color: var(--text); }
    .meta { color: var(--muted); font-size: 0.8rem; margin-top: 6px; }

    .bar-wrap { margin-top: 12px; }
    .bar {
      position: relative;
      height: 10px;
      border-radius: 999px;
      overflow: hidden;
      display: flex;
      background: #e5e7eb;
    }
    .zone-cheat { width: 20%; background: var(--red-bar); }
    .zone-normal { width: 50%; background: var(--green-bar); }
    .zone-open { width: 30%; background: var(--amber-bar); }
    .marker {
      position: absolute;
      top: -3px;
      width: 4px;
      height: 16px;
      border-radius: 2px;
      background: #111827;
      box-shadow: 0 0 0 2px #ffffff;
      transform: translateX(-50%);
      transition: left 0.25s ease;
    }
    .bar-labels {
      display: flex;
      justify-content: space-between;
      font-size: 0.72rem;
      color: var(--muted);
      margin-top: 6px;
    }

    .chart-card { margin-bottom: 16px; }
    svg.chart {
      width: 100%;
      height: 145px;
      display: block;
      background: var(--panel-2);
      border: 1px solid var(--border);
      border-radius: 10px;
    }

    .toolbar {
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: center;
      gap: 10px;
      margin-bottom: 12px;
    }
    .btns { display: flex; gap: 6px; flex-wrap: wrap; }
    button, a.btn {
      background: var(--panel-2);
      color: #374151;
      border: 1px solid var(--border);
      padding: 6px 12px;
      border-radius: 8px;
      font-size: 0.8rem;
      font-weight: 500;
      cursor: pointer;
      text-decoration: none;
      transition: background 0.15s, border-color 0.15s;
    }
    button:hover, a.btn:hover { background: #f3f4f6; border-color: #d1d5db; }
    button.active { background: #111827; border-color: #111827; color: #ffffff; font-weight: 600; }
    .table-scroll { overflow-x: auto; }
    table { width: 100%; border-collapse: collapse; font-size: 0.85rem; }
    th, td { text-align: left; padding: 10px 10px; border-bottom: 1px solid var(--border); white-space: nowrap; }
    th { color: var(--muted); font-weight: 600; font-size: 0.78rem; }
    tr:last-child td { border-bottom: none; }
    .tag { display: inline-block; padding: 3px 9px; border-radius: 999px; font-size: 0.73rem; font-weight: 600; }
    .tag-NORMAL { background: var(--green-soft); color: var(--green); }
    .tag-CHEAT { background: var(--red-soft); color: var(--red); }
    .tag-UNFASTENED { background: var(--amber-soft); color: var(--amber); }
    .tag-SENSOR_ERROR, .tag-UNKNOWN { background: #f1f5f9; color: #475569; }
    .empty { color: var(--muted); text-align: center; padding: 20px; }
    footer { color: var(--muted); font-size: 0.76rem; text-align: center; margin-top: 16px; }
  </style>
</head>
<body>
  <div class="wrap">
    <header>
      <div>
        <h1>Akıllı Emniyet Kemeri Paneli</h1>
        <div class="sub">ESP32-S3 Uzak Sunucu Telemetri &amp; Hile Algılama</div>
      </div>
      <div style="display:flex;align-items:center;gap:10px;">
        <span id="connPill" class="pill offline"><span class="dot"></span><span id="connText">Çevrimdışı</span></span>
        <span id="lastTime" style="color:var(--muted);font-size:0.8rem;">Son: -</span>
      </div>
    </header>

    <div id="banner" class="banner UNKNOWN">ESP32-S3 bağlantısı bekleniyor...</div>

    <div class="grid">
      <div class="card">
        <div class="label">Bel – Koltuk Mesafesi</div>
        <div class="value" id="distVal">0.0 cm</div>
        <div class="bar-wrap">
          <div class="bar">
            <div class="zone-cheat"></div>
            <div class="zone-normal"></div>
            <div class="zone-open"></div>
            <div id="distMarker" class="marker" style="left:0%;"></div>
          </div>
          <div class="bar-labels">
            <span>0</span><span>Hile (&lt;<span id="thCheat">10</span>)</span><span>Normal</span><span>&gt;<span id="thNorm">35</span> cm</span>
          </div>
        </div>
      </div>

      <div class="card">
        <div class="label">İhlal Sayaçları</div>
        <div class="value" style="color:var(--red);" id="cheatCnt">0</div>
        <div class="meta">Hile girişimi &bull; Takılmama: <b id="unfastCnt" style="color:var(--amber);">0</b></div>
      </div>

      <div class="card">
        <div class="label">Araç &amp; Cihaz</div>
        <div style="font-size:1.3rem;font-weight:700;margin-top:4px;color:var(--text);" id="plateVal">-</div>
        <div class="meta">ID: <span id="devId">-</span><br/>Wi-Fi: <span id="rssiVal">-</span> dBm &bull; Çalışma: <span id="upVal">0</span> sn</div>
      </div>
    </div>

    <div class="card chart-card">
      <div class="toolbar" style="margin-bottom:8px;">
        <div class="label" style="margin:0;">Son Ölçümler (Mesafe Grafiği — cm)</div>
        <div style="font-size:0.74rem;color:var(--muted);">Kırmızı çizgi: Hile eşiği &bull; Yeşil çizgi: Normal üst sınır</div>
      </div>
      <svg id="distChart" class="chart" viewBox="0 0 600 145" preserveAspectRatio="none"></svg>
    </div>

    <div class="card">
      <div class="toolbar">
        <div class="label" style="margin:0;font-size:0.9rem;color:var(--text);font-weight:600;">Olay Geçmişi</div>
        <div class="btns">
          <button class="active" data-filter="events" onclick="setFilter('events', this)">Durum Değişimleri</button>
          <button data-filter="cheat" onclick="setFilter('cheat', this)">Sadece Hile</button>
          <button data-filter="all" onclick="setFilter('all', this)">Tüm Kayıtlar</button>
          <a class="btn" href="/api/export" target="_blank">JSON İndir</a>
        </div>
      </div>
      <div class="table-scroll">
        <table>
          <thead><tr><th>Tarih / Saat</th><th>Plaka</th><th>Durum</th><th>Mesafe</th><th>Tetik</th></tr></thead>
          <tbody id="histBody"><tr><td colspan="5" class="empty">Henüz veri gelmedi.</td></tr></tbody>
        </table>
      </div>
    </div>

    <footer>1.5 saniyede bir otomatik yenilenir &bull; ESP32-S3 Uzak İzleme Paneli</footer>
  </div>

  <script>
    let currentFilter = 'events';

    function setFilter(mode, btn) {
      currentFilter = mode;
      document.querySelectorAll('.btns button').forEach(b => b.classList.remove('active'));
      btn.classList.add('active');
      refresh();
    }

    function drawChart(points, cheatMax, normMax) {
      const svg = document.getElementById('distChart');
      const W = 600, H = 145, pad = 12, maxY = Math.max(50, normMax + 15);
      const yPos = v => H - pad - (Math.min(maxY, Math.max(0, v)) / maxY) * (H - pad * 2);

      let html = '';
      html += `<line x1="0" y1="${yPos(cheatMax)}" x2="${W}" y2="${yPos(cheatMax)}" stroke="#fca5a5" stroke-dasharray="4 4" stroke-width="1.2"/>`;
      html += `<line x1="0" y1="${yPos(normMax)}" x2="${W}" y2="${yPos(normMax)}" stroke="#86efac" stroke-dasharray="4 4" stroke-width="1.2"/>`;

      if (!points || points.length === 0) {
        html += `<text x="${W/2}" y="${H/2}" fill="#9ca3af" font-size="13" text-anchor="middle">Veri bekleniyor...</text>`;
        svg.innerHTML = html;
        return;
      }

      const step = points.length > 1 ? W / (points.length - 1) : 0;
      const path = points.map((p, i) => `${i === 0 ? 'M' : 'L'}${(i * step).toFixed(1)},${yPos(p.d).toFixed(1)}`).join(' ');
      html += `<path d="${path}" fill="none" stroke="#3b82f6" stroke-width="2.2" stroke-linejoin="round"/>`;

      const last = points[points.length - 1];
      const lx = points.length > 1 ? W - 4 : W / 2;
      const color = last.s === 'CHEAT' ? '#dc2626' : (last.s === 'NORMAL' ? '#16a34a' : '#d97706');
      html += `<circle cx="${lx}" cy="${yPos(last.d).toFixed(1)}" r="4.5" fill="${color}" stroke="#ffffff" stroke-width="2"/>`;
      svg.innerHTML = html;
    }

    async function refresh() {
      try {
        const res = await fetch('/api/latest?filter=' + currentFilter, { cache: 'no-store' });
        const data = await res.json();
        const t = data.latest;
        const th = t.thresholds || { cheat_max_cm: 10, normal_max_cm: 35 };

        const pill = document.getElementById('connPill');
        pill.className = 'pill ' + (data.online ? 'online' : 'offline');
        document.getElementById('connText').textContent = data.online ? 'Çevrimiçi' : 'Çevrimdışı';
        document.getElementById('lastTime').textContent = 'Son: ' + (t.updated_at || '-');

        const banner = document.getElementById('banner');
        banner.className = 'banner ' + (t.status_code || 'UNKNOWN');
        banner.textContent = t.status_label || 'Bilinmiyor';

        const dist = Number(t.distance_cm || 0);
        document.getElementById('distVal').textContent = dist.toFixed(1) + ' cm';
        document.getElementById('thCheat').textContent = th.cheat_max_cm;
        document.getElementById('thNorm').textContent = th.normal_max_cm;

        const pct = Math.max(0, Math.min(100, (dist / 50) * 100));
        document.getElementById('distMarker').style.left = pct.toFixed(1) + '%';

        document.getElementById('cheatCnt').textContent = t.cheat_alert_count || 0;
        document.getElementById('unfastCnt').textContent = t.unfastened_alert_count || 0;
        document.getElementById('plateVal').textContent = t.vehicle_plate || '-';
        document.getElementById('devId').textContent = t.device_id || '-';
        document.getElementById('rssiVal').textContent = t.rssi_dbm ?? '-';
        document.getElementById('upVal').textContent = t.uptime_sec ?? 0;

        drawChart(data.points || [], Number(th.cheat_max_cm), Number(th.normal_max_cm));

        const body = document.getElementById('histBody');
        if (!data.history || data.history.length === 0) {
          body.innerHTML = '<tr><td colspan="5" class="empty">Bu filtrede kayıt yok.</td></tr>';
        } else {
          body.innerHTML = data.history.map(item => `
            <tr>
              <td>${item.updated_at}</td>
              <td>${item.vehicle_plate || '-'}</td>
              <td><span class="tag tag-${item.status_code}">${item.status_label}</span></td>
              <td><b>${Number(item.distance_cm).toFixed(1)} cm</b></td>
              <td>${item.trigger || '-'}</td>
            </tr>
          `).join('');
        }
      } catch (err) {
        console.error(err);
      }
    }

    refresh();
    setInterval(refresh, 1500);
  </script>
</body>
</html>
"""


class TelemetryHandler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        path_info = str(args[0]) if args else ""
        if "/api/latest" in path_info or "/health" in path_info:
            return
        super().log_message(fmt, *args)

    def _send_json(self, code, obj):
        payload = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(payload)

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, X-API-Key")
        self.end_headers()

    def do_GET(self):
        path_only = self.path.split("?", 1)[0]
        query = self.path.split("?", 1)[1] if "?" in self.path else ""

        if path_only in ("/", "/index.html"):
            body = DASHBOARD_HTML.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)
        elif path_only == "/health":
            self._send_json(200, {"status": "ok", "uptime_epoch": time.time()})
        elif path_only == "/api/latest":
            filter_mode = "events"
            for part in query.split("&"):
                if part.startswith("filter="):
                    filter_mode = part.split("=", 1)[1]
            is_online = (last_seen_epoch > 0) and ((time.time() - last_seen_epoch) <= STALE_SEC)
            self._send_json(
                200,
                {
                    "online": is_online,
                    "stale_after_sec": STALE_SEC,
                    "latest": latest_telemetry,
                    "points": recent_points[-MAX_CHART_POINTS:],
                    "history": fetch_history(filter_mode, limit=30),
                },
            )
        elif path_only == "/api/export":
            self._send_json(200, fetch_history("all", limit=200))
        else:
            self._send_json(404, {"error": "Not found"})

    def do_POST(self):
        global last_seen_epoch
        path_only = self.path.split("?", 1)[0]

        if path_only == "/api/telemetry":
            if self.headers.get("X-API-Key", "") != API_KEY:
                self._send_json(401, {"error": "Unauthorized API Key"})
                return
            length = int(self.headers.get("Content-Length", "0"))
            raw_body = self.rfile.read(length).decode("utf-8", errors="replace")
            try:
                data = json.loads(raw_body)
                now_utc = datetime.now(timezone.utc)
                ts_str = datetime.fromtimestamp(now_utc.timestamp() + 3 * 3600, tz=timezone.utc).strftime(
                    "%d.%m %H:%M:%S"
                )
                epoch_ts = now_utc.timestamp()

                data["updated_at"] = ts_str
                data["received_epoch"] = epoch_ts
                latest_telemetry.update(data)
                last_seen_epoch = epoch_ts

                recent_points.append(
                    {
                        "t": ts_str[-8:],
                        "d": float(data.get("distance_cm", 0.0)),
                        "s": str(data.get("status_code", "UNKNOWN")),
                    }
                )
                if len(recent_points) > MAX_CHART_POINTS:
                    del recent_points[:-MAX_CHART_POINTS]

                save_event(data, ts_str, epoch_ts)
                print(
                    f"[{ts_str}] {data.get('vehicle_plate','-')} | "
                    f"{data.get('status_code')} | {data.get('distance_cm')} cm | {data.get('trigger')}"
                )
                self._send_json(200, {"status": "ok", "received": True, "server_time": ts_str})
            except Exception as exc:
                self._send_json(400, {"error": str(exc)})

        elif path_only == "/api/clear":
            if self.headers.get("X-API-Key", "") != API_KEY:
                self._send_json(401, {"error": "Unauthorized API Key"})
                return
            with db_lock:
                conn = sqlite3.connect(DB_PATH)
                conn.execute("DELETE FROM telemetry_events")
                conn.commit()
                conn.close()
            recent_points.clear()
            latest_telemetry.clear()
            latest_telemetry.update(DEFAULT_LATEST)
            last_seen_epoch = 0.0
            self._send_json(200, {"status": "cleared"})
        else:
            self._send_json(404, {"error": "Not found"})


if __name__ == "__main__":
    init_db()
    print("=" * 64)
    print(" ESP32-S3 EMNIYET KEMERI UZAK SUNUCUSU CALISIYOR")
    print("=" * 64)
    print(f" -> Port       : {PORT}")
    print(f" -> Panel      : http://0.0.0.0:{PORT}/")
    print(f" -> Telemetry  : POST /api/telemetry  (Header: X-API-Key)")
    print(f" -> Health     : GET  /health")
    print(f" -> DB Dosyasi : {DB_PATH}")
    print("=" * 64)
    server = ThreadingHTTPServer(("0.0.0.0", PORT), TelemetryHandler)
    server.serve_forever()
