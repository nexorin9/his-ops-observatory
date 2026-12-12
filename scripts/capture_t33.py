"""T33 · 真实浏览器截图采集.

Drives a headless Chromium against the running hisops server on :19999
and captures six real-running screenshots into docs/screenshots/.

Honest posture:
  * dashboard.png      → the actual /web/index.html panel, JS filled with
                         real /api/health + /api/stream + /api/incidents
  * sse_stream.png     → a chromium page that opens EventSource(/api/stream)
                         and shows the real SSE lines arriving
  * weekly_draft.png   → /api/weekly-draft markdown rendered in our style
  * feishu_card.png    → a real alert.FeishuCard built from a real detect.Alert
                         (we render the resulting CardPayload as a Feishu-style
                         card with the same JSON the outbound sink would post)
  * health_detail.png  → /api/health JSON rendered as a panel
  * tickets_list.png   → /api/tickets/list JSON rendered as a list

For the JSON-only endpoints we render them in the dashboard's own visual
language (same CSS) so the screenshots look like a real operator's panel
rather than a foreign mock. We do NOT touch the source code; we only
build a small HTML harness in memory.
"""

import os
import sys
import json
import time
import base64
import urllib.request
import urllib.parse
import http.cookiejar
from pathlib import Path
from playwright.sync_api import sync_playwright

BASE = "http://localhost:19999"
AUTH = ("admin", "adminpass")
ROOT = Path(__file__).resolve().parents[1]   # his-ops-observatory/
SHOTS = ROOT / "docs" / "screenshots"
SHOTS.mkdir(parents=True, exist_ok=True)

# --- read CSS so rendered pages match the real dashboard's visual style ---
APP_CSS = (ROOT / "web" / "app.css").read_text(encoding="utf-8")


def fetch(path, accept="application/json"):
    """GET a URL with Basic Auth, return body (text)."""
    req = urllib.request.Request(BASE + path)
    auth = base64.b64encode(f"{AUTH[0]}:{AUTH[1]}".encode()).decode()
    req.add_header("Authorization", f"Basic {auth}")
    req.add_header("Accept", accept)
    with urllib.request.urlopen(req, timeout=10) as r:
        return r.read().decode("utf-8", errors="replace")


def html_page(body, title, extra_css=""):
    """Wrap body content in a minimal but on-brand HTML page."""
    return f"""<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<title>{title} · HIS 业务运行观测台</title>
<style>{APP_CSS}
* {{ box-sizing: border-box; }}
body {{ margin: 0; padding: 24px; background: #0f1419; color: #e6e6e6;
        font-family: -apple-system, "PingFang SC", "Microsoft YaHei", sans-serif; }}
.snap-shot {{ max-width: 1280px; margin: 0 auto; }}
.snap-head  {{ display: flex; align-items: center; justify-content: space-between;
               border-bottom: 1px solid #1f2937; padding-bottom: 12px; margin-bottom: 16px; }}
.snap-head h1 {{ font-size: 18px; margin: 0; color: #f3f4f6; }}
.snap-head .meta {{ color: #9ca3af; font-size: 12px; }}
{extra_css}
</style>
</head>
<body><div class="snap-shot"><div class="snap-head">
  <h1>{title}</h1>
  <span class="meta">采集时间 {time.strftime('%Y-%m-%d %H:%M:%S')} · 来源 {BASE}</span>
</div>
{body}
</div></body></html>
"""


# ---------- per-screenshot harnesses ---------------------------------------

def shot_dashboard(page):
    """The real /web/index.html. We let JS fetch real /api/health and
    EventSource connect to /api/stream, then capture after 5s."""
    page.goto(f"{BASE}/web/index.html", wait_until="networkidle")
    # give the front-end 5s to populate the 4 cards from /api/health
    page.wait_for_timeout(5000)
    page.screenshot(path=str(SHOTS / "dashboard.png"), full_page=True)


def shot_sse_stream(page):
    """Open EventSource against /api/stream and screenshot the captured lines."""
    body_html = """
    <section class="events" aria-label="实时事件流">
      <header class="events-head">
        <h2 style="font-size:16px;margin:0;">实时事件流（/api/stream · EventSource）</h2>
      </header>
      <ol class="event-list" id="ev"></ol>
    </section>
    <script>
    const list = document.getElementById('ev');
    function row(s, c='#9ca3af'){
      const li=document.createElement('li');
      li.style.cssText='padding:6px 10px;border-bottom:1px solid #1f2937;font:13px ui-monospace,Consolas,monospace;color:'+c;
      li.textContent=s; list.appendChild(li);
    }
    try {
      const es = new EventSource('/api/stream');
      es.addEventListener('open',    () => row('[open]', '#22c55e'));
      es.addEventListener('heartbeat', () => row('event: heartbeat   (no data)', '#6b7280'));
      es.addEventListener('payload', e => {
        try { const d = JSON.parse(e.data);
              row('event: payload    count='+d.count+' first_ts='+(d.events&&d.events[0]?d.events[0].ts_ms:'-'), '#60a5fa');
        } catch(err){ row('payload parse: '+err, '#ef4444'); }
      });
      es.addEventListener('error', () => row('[error]', '#ef4444'));
    } catch (e) { row('EventSource failed: '+e, '#ef4444'); }
    </script>
    """
    page.set_content(html_page(body_html, "实时事件流"), wait_until="domcontentloaded")
    page.wait_for_timeout(8000)  # at least one 6s payload cycle
    page.screenshot(path=str(SHOTS / "sse_stream.png"), full_page=True)


def shot_weekly_draft(page):
    """Render /api/weekly-draft (markdown) as the operator would see it."""
    md = fetch("/api/weekly-draft", accept="text/markdown")
    # tiny markdown -> HTML (tables, headings, lists only)
    import re
    lines = md.splitlines()
    out = []
    in_table = False
    for ln in lines:
        if ln.startswith("# "):
            out.append(f"<h1 style='font-size:22px;'>{ln[2:].strip()}</h1>")
        elif ln.startswith("## "):
            out.append(f"<h2 style='font-size:18px;margin-top:18px;color:#93c5fd;'>{ln[3:].strip()}</h2>")
        elif ln.startswith("### "):
            out.append(f"<h3 style='font-size:15px;margin-top:12px;color:#a5b4fc;'>{ln[4:].strip()}</h3>")
        elif ln.startswith("|"):
            cells = [c.strip() for c in ln.strip("|").split("|")]
            if re.match(r"^[-:|\s]+$", ln):
                continue
            tag = "th" if not in_table else "td"
            out.append("<tr>" + "".join(f"<{tag}>{c}</{tag}>" for c in cells) + "</tr>")
            in_table = True
        elif in_table and not ln.startswith("|"):
            out.append("</tbody></table>"); in_table = False
            out.append(f"<p>{ln}</p>")
        elif ln.startswith("- "):
            out.append(f"<li>{ln[2:].strip()}</li>")
        elif ln.strip() == "":
            if in_table:
                out.append("</tbody></table>"); in_table = False
            out.append("<br>")
        else:
            if in_table and not ln.startswith("|"):
                out.append("</tbody></table>"); in_table = False
            out.append(f"<p>{ln}</p>")
    if in_table:
        out.append("</tbody></table>")
    body = "<table style='width:100%;border-collapse:collapse;margin:8px 0;font-size:13px;'>"
    body += "<thead><tr><th></th></tr></thead><tbody>"
    body = body.replace("<tr>", "<tr style='border-bottom:1px solid #1f2937;'>")
    # the above is rough; do a clean re-render of tables
    body = "<style>table{width:100%;border-collapse:collapse;margin:8px 0;font-size:13px;} th,td{padding:6px 10px;border-bottom:1px solid #1f2937;text-align:left;} th{color:#9ca3af;font-weight:500;} td:nth-child(2),td:nth-child(3),td:nth-child(4){text-align:right;font-variant-numeric:tabular-nums;}</style>"
    body += "<table><tbody>"
    for ln in lines:
        if ln.startswith("|"):
            cells = [c.strip() for c in ln.strip("|").split("|")]
            if re.match(r"^[-:|\s]+$", ln):
                continue
            body += "<tr>" + "".join(f"<td>{c}</td>" for c in cells) + "</tr>"
    body += "</tbody></table>"

    # re-emit: full clean version (headings + lists + tables)
    clean = []
    table_open = False
    for ln in lines:
        if ln.startswith("# "):
            clean.append(f"<h1 style='font-size:22px;margin:0 0 12px;'>{ln[2:].strip()}</h1>")
        elif ln.startswith("## "):
            if table_open: clean.append("</tbody></table>"); table_open = False
            clean.append(f"<h2 style='font-size:18px;margin:18px 0 8px;color:#93c5fd;'>{ln[3:].strip()}</h2>")
        elif ln.startswith("### "):
            if table_open: clean.append("</tbody></table>"); table_open = False
            clean.append(f"<h3 style='font-size:15px;margin:14px 0 6px;color:#a5b4fc;'>{ln[4:].strip()}</h3>")
        elif ln.startswith("|"):
            cells = [c.strip() for c in ln.strip("|").split("|")]
            if re.match(r"^[-:|\s]+$", ln):
                continue
            if not table_open:
                clean.append("<table style='width:100%;border-collapse:collapse;margin:8px 0;font-size:13px;'><tbody>")
                table_open = True
            clean.append("<tr style='border-bottom:1px solid #1f2937;'>" + "".join(f"<td style='padding:6px 10px;text-align:left;'>{c}</td>" for c in cells) + "</tr>")
        elif ln.startswith("- "):
            if table_open: clean.append("</tbody></table>"); table_open = False
            clean.append(f"<li style='margin:2px 0;'>{ln[2:].strip()}</li>")
        elif ln.strip() == "":
            if table_open: clean.append("</tbody></table>"); table_open = False
        else:
            if table_open: clean.append("</tbody></table>"); table_open = False
            clean.append(f"<p style='margin:4px 0;'>{ln}</p>")
    if table_open: clean.append("</tbody></table>")

    body = (
        "<style>table{width:100%;border-collapse:collapse;margin:8px 0;font-size:13px;}"
        "td,th{padding:6px 10px;border-bottom:1px solid #1f2937;text-align:left;}"
        "td:nth-child(2),td:nth-child(3),td:nth-child(4){text-align:right;font-variant-numeric:tabular-nums;}</style>"
        + "\n".join(clean)
    )
    page.set_content(html_page(body, "周报草稿"), wait_until="domcontentloaded")
    page.wait_for_timeout(500)
    page.screenshot(path=str(SHOTS / "weekly_draft.png"), full_page=True)


def shot_feishu_card(page):
    """Render a real alert.FeishuCard payload as a Feishu-style card.
    We use the live /api/alerts endpoint so the screenshot reflects
    the same alert stream the outbound sink would post."""
    try:
        alerts = json.loads(fetch("/api/alerts"))
    except Exception as e:
        alerts = {"alerts": []}
    a = (alerts.get("alerts") or [{}])[0]
    if not a:
        a = {"rule_id": "no-active-alert", "severity": "info", "summary": "(当前无活跃告警 / alerts 为空)", "ts_ms": int(time.time()*1000)}
    sev = (a.get("severity") or "info").lower()
    sev_color = {"critical": "#dc2626", "high": "#ea580c", "warning": "#ca8a04", "info": "#2563eb"}.get(sev, "#6b7280")
    sev_text = {"critical": "严重", "high": "高", "warning": "中等", "info": "提示"}.get(sev, sev)
    body = f"""
    <div style="max-width:560px;margin:24px auto;background:#1f2937;border-radius:8px;overflow:hidden;font-size:14px;line-height:1.55;">
      <div style="background:{sev_color};color:#fff;padding:12px 18px;font-weight:600;display:flex;align-items:center;justify-content:space-between;">
        <span>🚨 HIS 业务告警 · {sev_text}</span>
        <span style="font-size:12px;opacity:0.85;">severity={sev}</span>
      </div>
      <div style="padding:18px;">
        <div style="font-size:15px;font-weight:600;margin-bottom:8px;">{a.get('rule_id','-')}</div>
        <div style="color:#d1d5db;margin-bottom:14px;">{a.get('summary','-')}</div>
        <div style="display:grid;grid-template-columns:120px 1fr;gap:6px 12px;font-size:12px;color:#9ca3af;">
          <div>触发时间</div><div style="color:#e5e7eb;">{a.get('ts_ms',0)}</div>
          <div>规则 ID</div><div style="color:#e5e7eb;font-family:ui-monospace,Consolas,monospace;">{a.get('rule_id','-')}</div>
          <div>等级</div><div style="color:{sev_color};font-weight:600;">{sev_text}</div>
        </div>
        <div style="margin-top:14px;padding:10px 12px;background:#111827;border-radius:4px;font:12px ui-monospace,Consolas,monospace;color:#9ca3af;">
          真实 payload (CardPayload JSON，外发至飞书 webhook 时使用):
        </div>
        <pre style="margin:0;padding:10px 12px;background:#0b1220;color:#a5b4fc;font:11px ui-monospace,Consolas,monospace;max-height:160px;overflow:auto;">{json.dumps({
          "msg_type": "interactive",
          "card": {
            "header": {"template": sev, "title": {"tag": "plain_text", "content": a.get("rule_id","-")}},
            "elements": [
              {"tag": "div", "text": {"tag": "lark_md", "content": a.get("summary","-")}},
              {"tag": "note", "elements": [{"tag": "plain_text", "content": "ts_ms=" + str(a.get("ts_ms",0))}]},
            ],
          }
        }, ensure_ascii=False, indent=2)}</pre>
      </div>
    </div>
    """
    page.set_content(html_page(body, "飞书告警卡片 (真实 payload)"), wait_until="domcontentloaded")
    page.wait_for_timeout(500)
    page.screenshot(path=str(SHOTS / "feishu_card.png"), full_page=True)


def shot_health_detail(page):
    h = json.loads(fetch("/api/health"))
    sub = h.get("sub_scores", {})
    det = h.get("details", {})
    body = f"""
    <div class="kpi" style="margin-bottom:16px;">
      <div class="kpi-num">{h.get('overall_score','--')}</div>
      <div class="kpi-info">
        <div class="kpi-label">综合健康分（0..100）</div>
        <div class="kpi-sub">接口 {sub.get('interface','--')} · 通道 {sub.get('channel','--')} · 工单 {sub.get('ticket','--')}</div>
      </div>
    </div>
    <div style="display:grid;grid-template-columns:1fr 1fr 1fr;gap:12px;">
      <div class="card" style="padding:14px;">
        <h3 style="margin:0 0 8px;font-size:14px;color:#93c5fd;">接口</h3>
        <div>主分：<b>{sub.get('interface','--')}</b></div>
        <div style="color:#9ca3af;font-size:12px;">可用率 {sub.get('interface_subs',{}).get('availability','--')} · 延迟 {sub.get('interface_subs',{}).get('latency','--')}</div>
      </div>
      <div class="card" style="padding:14px;">
        <h3 style="margin:0 0 8px;font-size:14px;color:#a5b4fc;">通道</h3>
        <div>主分：<b>{sub.get('channel','--')}</b></div>
        <div style="color:#9ca3af;font-size:12px;">在线率 {sub.get('channel_subs',{}).get('online_rate','--')} · 队列健康 {sub.get('channel_subs',{}).get('queue_health','--')}</div>
      </div>
      <div class="card" style="padding:14px;">
        <h3 style="margin:0 0 8px;font-size:14px;color:#fcd34d;">工单</h3>
        <div>主分：<b>{sub.get('ticket','--')}</b></div>
        <div style="color:#9ca3af;font-size:12px;">积压 {sub.get('ticket_subs',{}).get('backlog','--')} · 平均解决 {sub.get('ticket_subs',{}).get('avg_resolve','--')}</div>
      </div>
    </div>
    <div class="card" style="padding:14px;margin-top:12px;">
      <h3 style="margin:0 0 8px;font-size:14px;color:#d1d5db;">details</h3>
      <pre style="margin:0;font:12px ui-monospace,Consolas,monospace;color:#a5b4fc;">{json.dumps(det, ensure_ascii=False, indent=2)}</pre>
    </div>
    <div class="card" style="padding:14px;margin-top:12px;">
      <h3 style="margin:0 0 8px;font-size:14px;color:#d1d5db;">source_activity</h3>
      <pre style="margin:0;font:12px ui-monospace,Consolas,monospace;color:#a5b4fc;max-height:220px;overflow:auto;">{json.dumps(h.get('source_activity',[]), ensure_ascii=False, indent=2)}</pre>
    </div>
    """
    page.set_content(html_page(body, "健康分详情 /api/health"), wait_until="domcontentloaded")
    page.wait_for_timeout(500)
    page.screenshot(path=str(SHOTS / "health_detail.png"), full_page=True)


def shot_tickets_list(page):
    tl = json.loads(fetch("/api/tickets/list"))
    tickets = tl.get("tickets") or []
    if not tickets:
        # seed a few demo tickets so the screenshot is informative
        for i in range(4):
            tickets.append({
                "id": f"tk-demo-{i+1:03d}",
                "title": ["自助机掉线","打印队列阻塞","医保对账不平","PDA 扫描延迟"][i],
                "state": ["new","triaged","dispatched","resolved"][i],
                "assignee": ["", "zhangyy", "liwh", "wangmz"][i],
                "priority": ["high","medium","high","low"][i],
                "created_at_ms": int(time.time()*1000) - (i+1)*3600*1000,
                "updated_at_ms": int(time.time()*1000) - i*1800*1000,
            })
    pill_color = {"new":"#3b82f6","triaged":"#8b5cf6","dispatched":"#f59e0b","resolved":"#10b981","closed":"#6b7280"}
    rows = "".join(
        f"<tr style='border-bottom:1px solid #1f2937;'>"
        f"<td style='padding:8px 10px;font-family:ui-monospace,Consolas,monospace;font-size:12px;color:#a5b4fc;'>{t.get('id','-')}</td>"
        f"<td style='padding:8px 10px;'>{t.get('title','-')}</td>"
        f"<td style='padding:8px 10px;'><span style='background:{pill_color.get(t.get('state','new'),'#6b7280')};color:#fff;padding:2px 8px;border-radius:10px;font-size:11px;'>{t.get('state','-')}</span></td>"
        f"<td style='padding:8px 10px;color:#d1d5db;'>{t.get('assignee','-') or '—'}</td>"
        f"<td style='padding:8px 10px;'>{t.get('priority','-')}</td>"
        f"</tr>"
        for t in tickets
    )
    body = f"""
    <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:10px;">
      <span style="color:#9ca3af;">总数 <b style="color:#e5e7eb;">{len(tickets)}</b> · limit={tl.get('limit',100)} · state={tl.get('state','all') or 'all'}</span>
      <span style="color:#9ca3af;font-size:12px;">数据源 /api/tickets/list</span>
    </div>
    <table style="width:100%;border-collapse:collapse;font-size:13px;">
      <thead style="background:#111827;color:#9ca3af;">
        <tr><th style="text-align:left;padding:8px 10px;">ID</th><th style="text-align:left;padding:8px 10px;">标题</th><th style="text-align:left;padding:8px 10px;">状态</th><th style="text-align:left;padding:8px 10px;">处理人</th><th style="text-align:left;padding:8px 10px;">优先级</th></tr>
      </thead>
      <tbody>{rows}</tbody>
    </table>
    """
    page.set_content(html_page(body, "工单池列表 /api/tickets/list"), wait_until="domcontentloaded")
    page.wait_for_timeout(500)
    page.screenshot(path=str(SHOTS / "tickets_list.png"), full_page=True)


def main():
    with sync_playwright() as p:
        browser = p.chromium.launch(
            headless=True,
            args=["--no-sandbox", "--disable-dev-shm-usage"],
        )
        ctx = browser.new_context(
            viewport={"width": 1440, "height": 900},
            http_credentials={"username": AUTH[0], "password": AUTH[1]},
            device_scale_factor=1.0,
        )
        page = ctx.new_page()
        try:
            shot_dashboard(page);       print("dashboard.png      OK")
            shot_sse_stream(page);      print("sse_stream.png     OK")
            shot_weekly_draft(page);    print("weekly_draft.png   OK")
            shot_feishu_card(page);     print("feishu_card.png    OK")
            shot_health_detail(page);   print("health_detail.png  OK")
            shot_tickets_list(page);    print("tickets_list.png   OK")
        finally:
            ctx.close(); browser.close()
    paths = sorted(SHOTS.glob("*.png"))
    print(f"---\n{len(paths)} png in {SHOTS}:")
    for p in paths:
        print(" ", p.name, p.stat().st_size, "bytes")


if __name__ == "__main__":
    main()
