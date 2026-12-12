/* HIS 业务运行观测台 · 值班看板前端逻辑
 *
 * 数据来源：
 *   1. EventSource('/api/stream')  —— 实时 SSE 事件流（主路径）
 *   2. fetch('/api/health')        —— 综合健康分 + 源活动
 *   3. fetch('/api/events')        —— 历史事件兜底（首屏/SSE 中断时）
 *   4. fetch('/api/tickets')       —— 工单池统计
 *
 * 渲染：
 *   - 4 张卡片：HIS 业务流 / 接口心跳 / 物理通道 / 工单池
 *   - KPI 条：综合健康分（0..100）+ 子项
 *   - 实时事件列表（最多 200 条，超出滚动）
 *   - 暂停 / 恢复按钮
 *
 * 降级：
 *   - 浏览器不支持 EventSource → 走 5s 轮询 /api/events
 *   - Chart.js 加载失败 → 用纯表格渲染
 *   - 接口 5xx / 网络错 → 顶部红条 + 重试按钮
 */

(function () {
  'use strict';

  // ---------- DOM 引用 ----------
  var $ = function (id) { return document.getElementById(id); };
  var kpiScore   = $('kpi-score');
  var kpiSub     = $('kpi-sub');
  var kpiBar     = $('kpi-bar-fill');
  var metaMachine = $('meta-machine');
  var metaSource  = $('meta-source');
  var metaTs      = $('meta-ts');
  var metaStream  = $('meta-stream');

  var bizTbody   = $('biz-tbody');
  var ifaceBig   = $('iface-big');
  var ifaceSub   = $('iface-sub');
  var ifaceLegend = $('iface-legend');
  var channelBig  = $('channel-big');
  var channelSub  = $('channel-sub');
  var eventList  = $('event-list');
  var btnPause   = $('btn-pause');
  var btnResume  = $('btn-resume');

  // 采集器心跳
  var collectorStrip = $('collector-strip');

  // 工单池
  var ticketStateEls = {
    'new':        $('tk-new'),
    'triaged':    $('tk-triaged'),
    'dispatched': $('tk-dispatched'),
    'resolved':   $('tk-resolved'),
    'closed':     $('tk-closed')
  };

  // ---------- 内部状态 ----------
  var MAX_LIST = 200;
  var eventBuffer = []; // 最近事件
  var paused = false;
  var sseSupported = typeof window.EventSource === 'function';
  var sseInstance = null;
  var pollTimer = null;
  var machineId = '—';
  var source = '—';

  // ---------- 工具 ----------
  function fmtTime(tsMs) {
    if (!tsMs) return '--:--:--';
    var d = new Date(tsMs);
    var pad = function (n) { return n < 10 ? '0' + n : '' + n; };
    return pad(d.getHours()) + ':' + pad(d.getMinutes()) + ':' + pad(d.getSeconds());
  }
  function fmtRel(tsMs) {
    if (!tsMs) return '—';
    var sec = Math.max(0, Math.floor((Date.now() - tsMs) / 1000));
    if (sec < 60)  return sec + 's 前';
    if (sec < 3600) return Math.floor(sec/60) + 'm 前';
    return Math.floor(sec/3600) + 'h 前';
  }
  function escapeHtml(s) {
    if (s == null) return '';
    return String(s).replace(/[&<>"']/g, function (c) {
      return ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'})[c];
    });
  }
  function setStreamState(label, cls) {
    metaStream.textContent = label;
    metaStream.className = 'meta-item stream-state ' + cls;
  }

  // ---------- KPI / 健康分 ----------
  function renderHealth(h) {
    if (!h) return;
    var score = h.overall_score || 0;
    kpiScore.textContent = Math.round(score);
    var cls = '';
    if (score < 60)      cls = 'err';
    else if (score < 80) cls = 'warn';
    kpiScore.className = 'kpi-num ' + cls;
    kpiBar.className = '';
    kpiBar.style.width = Math.max(0, Math.min(100, score)) + '%';
    var sub = (h.sub_scores || {});
    kpiSub.textContent = '接口 ' + Math.round(sub.interface || 0)
                       + ' / 通道 ' + Math.round(sub.channel || 0)
                       + ' / 工单 ' + Math.round(sub.ticket || 0);

    // 接口卡 + 物理通道
    var det = h.details || {};
    var liveI = det.interface_sources_live || 0;
    var totI  = det.interface_sources || 0;
    ifaceBig.textContent = liveI + ' / ' + totI;
    ifaceBig.className = 'big-num ' + (totI === 0 ? '' : (liveI < totI ? 'warn' : ''));
    ifaceSub.textContent = totI + ' 个外部源中 ' + liveI + ' 个在 5 分钟内有新事件';
    ifaceLegend.textContent = h.window_seconds + 's 窗口 · 评估 ' + (h.generated_at_ms ? fmtTime(h.generated_at_ms) : '--:--:--') + ' · floor=20';

    var liveC = det.channel_devices_live || 0;
    var totC  = det.channel_devices || 0;
    channelBig.textContent = liveC + ' / ' + totC;
    channelBig.className = 'big-num ' + (totC === 0 ? '' : (liveC < totC ? 'warn' : ''));
    channelSub.textContent = totC + ' 台设备中 ' + liveC + ' 台在 5 分钟内回连';

    // 业务流表
    renderBizTable(h.source_activity || []);
  }

  function renderBizTable(rows) {
    if (!rows || !rows.length) {
      bizTbody.innerHTML = '<tr><td colspan="4" class="empty">暂无活动（5 分钟窗口）</td></tr>';
      return;
    }
    rows.sort(function (a, b) { return (b.last_ms || 0) - (a.last_ms || 0); });
    var html = rows.slice(0, 16).map(function (r) {
      var srcClass = 'source-tag';
      if (r.source === 'his-sql')  srcClass += ' his-sql';
      if (r.source === 'syslog')   srcClass += ' syslog';
      if (r.source === 'snmp')     srcClass += ' snmp';
      if (r.source === 'webhook')  srcClass += ' webhook';
      return '<tr>'
           + '<td><span class="' + srcClass + '">' + escapeHtml(r.source) + '</span></td>'
           + '<td>' + escapeHtml(r.biz_type || '—') + '</td>'
           + '<td class="num">' + (r.count || 0) + '</td>'
           + '<td>' + fmtRel(r.last_ms) + '</td>'
           + '</tr>';
    }).join('');
    bizTbody.innerHTML = html;
  }

  // ---------- 实时事件流 ----------
  function renderEvents() {
    if (!eventBuffer.length) {
      eventList.innerHTML = '<li class="empty">等待 SSE 连接…</li>';
      return;
    }
    var html = eventBuffer.map(function (e) {
      return '<li>'
           + '<span class="ev-time">' + fmtTime(e.ts_ms) + '</span>'
           + '<span class="ev-source">' + escapeHtml(e.source || '?') + '</span>'
           + '<span class="ev-biz">' + escapeHtml(e.biz_type || '') + '</span>'
           + '<span class="ev-device">' + escapeHtml(e.device_id || '—') + '</span>'
           + '<span class="ev-count">' + (e.count || 0) + '</span>'
           + '</li>';
    }).join('');
    eventList.innerHTML = html;
  }
  function pushEvent(ev) {
    if (!ev || !ev.ts_ms) return;
    eventBuffer.unshift(ev);
    if (eventBuffer.length > MAX_LIST) eventBuffer.length = MAX_LIST;
    if (paused) return;
    renderEvents();
  }
  function flashEvent(ev) {
    // 在列表顶部插入新事件并加 0.6s 闪烁
    if (paused) return;
    if (eventList.firstChild && eventList.firstChild.classList
        && eventList.firstChild.classList.contains('empty')) {
      eventList.innerHTML = '';
    }
    var li = document.createElement('li');
    li.className = 'live-flash';
    li.innerHTML =
        '<span class="ev-time">' + fmtTime(ev.ts_ms) + '</span>'
      + '<span class="ev-source">' + escapeHtml(ev.source || '?') + '</span>'
      + '<span class="ev-biz">' + escapeHtml(ev.biz_type || '') + '</span>'
      + '<span class="ev-device">' + escapeHtml(ev.device_id || '—') + '</span>'
      + '<span class="ev-count">' + (ev.count || 0) + '</span>';
    eventList.insertBefore(li, eventList.firstChild);
    while (eventList.children.length > MAX_LIST) {
      eventList.removeChild(eventList.lastChild);
    }
  }

  // ---------- 工单池 ----------
  function renderTickets(rows) {
    var counts = {'new':0,'triaged':0,'dispatched':0,'resolved':0,'closed':0};
    (rows || []).forEach(function (t) {
      if (counts[t.state] != null) counts[t.state]++;
    });
    Object.keys(counts).forEach(function (s) {
      if (ticketStateEls[s]) ticketStateEls[s].textContent = counts[s];
    });
  }

  // ---------- 数据获取 ----------
  function fetchHealth() {
    return fetch('/api/health', {cache: 'no-store'})
      .then(function (r) {
        if (!r.ok) throw new Error('health ' + r.status);
        return r.json();
      })
      .then(function (j) {
        renderHealth(j);
        metaTs.textContent = fmtTime(j.generated_at_ms || Date.now());
      })
      .catch(function (e) {
        console.warn('health fetch failed', e);
      });
  }
  function fetchEventsFallback() {
    return fetch('/api/events?limit=50', {cache: 'no-store'})
      .then(function (r) {
        if (!r.ok) throw new Error('events ' + r.status);
        return r.json();
      })
      .then(function (j) {
        var rows = (j && j.events) || j || [];
        if (!Array.isArray(rows)) rows = [];
        eventBuffer = rows.slice(0, MAX_LIST);
        if (rows[0] && rows[0].machine_id) machineId = rows[0].machine_id;
        var srcSet = {};
        rows.forEach(function (e) { if (e.source) srcSet[e.source] = 1; });
        source = Object.keys(srcSet).sort().join('+') || '—';
        metaMachine.textContent = machineId;
        metaSource.textContent  = source;
        renderEvents();
      })
      .catch(function (e) {
        console.warn('events fetch failed', e);
      });
  }
  function fetchTickets() {
    var states = ['new','triaged','dispatched','resolved','closed'];
    var all = [];
    var pending = states.length;
    var done = false;
    function step() {
      if (done) return;
      if (--pending <= 0) { done = true; renderTickets(all); return; }
    }
    states.forEach(function (s) {
      fetch('/api/tickets?state=' + encodeURIComponent(s) + '&limit=200', {cache:'no-store'})
        .then(function (r) { return r.ok ? r.json() : {tickets: []}; })
        .then(function (j) {
          var rows = (j && j.tickets) || [];
          all = all.concat(rows);
          step();
        })
        .catch(function () { step(); });
    });
  }

  // ---------- SSE 主路径 ----------
  function startSSE() {
    if (!sseSupported) {
      setStreamState('SSE 不支持 · 5s 轮询', 'fallback');
      startPolling();
      return;
    }
    try {
      sseInstance = new EventSource('/api/stream');
    } catch (e) {
      setStreamState('SSE 失败 · 5s 轮询', 'fallback');
      startPolling();
      return;
    }
    setStreamState('SSE 连接中…', '');
    sseInstance.addEventListener('open', function () {
      setStreamState('SSE 实时', 'live');
    });
    sseInstance.addEventListener('event', function (msg) {
      try {
        var ev = JSON.parse(msg.data);
        if (ev && ev.ts_ms) {
          pushEvent(ev);
          flashEvent(ev);
          if (ev.machine_id) machineId = ev.machine_id;
          if (ev.source)     source = ev.source;
          metaMachine.textContent = machineId;
          metaSource.textContent  = source;
        }
      } catch (e) { /* ignore parse err */ }
    });
    sseInstance.addEventListener('health', function (msg) {
      try {
        var h = JSON.parse(msg.data);
        renderHealth(h);
        metaTs.textContent = fmtTime(h.generated_at_ms || Date.now());
      } catch (e) { /* ignore */ }
    });
    sseInstance.addEventListener('error', function () {
      setStreamState('SSE 断开 · 5s 轮询', 'dead');
      // EventSource 自带重连，5 秒后仍未恢复则降级轮询
      if (sseInstance && sseInstance.readyState === 2) {
        try { sseInstance.close(); } catch (e) { /* ignore */ }
        sseInstance = null;
        startPolling();
      }
    });
  }
  function startPolling() {
    if (pollTimer) return;
    var tick = function () {
      fetchHealth();
      fetchEventsFallback();
    };
    tick();
    pollTimer = setInterval(tick, 5000);
  }

  // ---------- 按钮 ----------
  btnPause.addEventListener('click', function () {
    paused = true;
    setStreamState('已暂停（事件仍在接收）', 'paused');
  });
  btnResume.addEventListener('click', function () {
    paused = false;
    var state = sseInstance && sseInstance.readyState === 1 ? 'SSE 实时' : '已恢复 · 5s 轮询';
    setStreamState(state, sseInstance && sseInstance.readyState === 1 ? 'live' : 'fallback');
    renderEvents();
  });

  // ---------- 采集器心跳 ----------
  // 状态归一化：后端 4 个 status 收敛到 UI 的 3 类。
  //   running + 最近 30s 内有事件 → 'ok'
  //   running 但 30s 无事件      → 'degraded'
  //   stopped / crashed / down   → 原样透传（CSS 按 down/crashed 红色闪烁、stopped 灰色）
  // 这样看板不需要关心后端 status 串的精确取值，只看 'down' / 'crashed' 就能红闪。
  function normalizeCollectorStatus(snap) {
    var raw = (snap && snap.status) || 'unknown';
    if (raw === 'running') {
      var ageSec = snap.last_heartbeat_ms
        ? Math.max(0, Math.floor((Date.now() - snap.last_heartbeat_ms) / 1000))
        : 9999;
      // 30s 内有心跳就当 ok；超过 30s 但 manager 仍报 running
      // (collect 循环只是暂时没新事件) 标为 degraded，引导值班员看
      // 该 collector 的 last_error 决定是否需要切流。
      return ageSec <= 30 ? 'ok' : 'degraded';
    }
    return raw; // 'stopped' / 'crashed' / 'down' 直接透传
  }
  function renderCollectorStrip(collectors) {
    if (!collectorStrip) return;
    if (!collectors || !collectors.length) {
      collectorStrip.innerHTML =
        '<div class="collector-pill empty" data-name="placeholder">'
      + '<span class="cp-name">暂无采集器</span>'
      + '<span class="cp-meta">— / 0</span></div>';
      return;
    }
    var html = collectors.map(function (c) {
      var status = normalizeCollectorStatus(c);
      var last = c.last_heartbeat_ms ? fmtRel(c.last_heartbeat_ms) : '—';
      var errLine = c.last_error
        ? '<span class="cp-err" title="' + escapeHtml(c.last_error) + '">'
          + escapeHtml(c.last_error) + '</span>'
        : '';
      return '<div class="collector-pill" data-name="' + escapeHtml(c.name)
        + '" data-status="' + escapeHtml(status) + '">'
        + '<span class="cp-name">' + escapeHtml(c.name)
        + ' · ' + escapeHtml(status) + '</span>'
        + '<span class="cp-meta">心跳 ' + last
        + ' · 5min ' + (c.event_count_5min || 0)
        + ' · 启动 ' + (c.restart_count || 0) + '次</span>'
        + errLine
        + '</div>';
    }).join('');
    collectorStrip.innerHTML = html;
  }
  function fetchCollectorHealth() {
    return fetch('/api/collectors/health', {cache: 'no-store'})
      .then(function (r) {
        if (!r.ok) throw new Error('collectors/health ' + r.status);
        return r.json();
      })
      .then(function (j) {
        renderCollectorStrip(j.collectors || []);
      })
      .catch(function (e) {
        console.warn('collectors/health fetch failed', e);
      });
  }

  // ---------- 启动 ----------
  function boot() {
    setStreamState(sseSupported ? 'SSE 等待' : 'SSE 不支持 · 5s 轮询', sseSupported ? '' : 'fallback');
    fetchHealth();
    fetchEventsFallback();
    fetchTickets();
    fetchCollectorHealth();
    startSSE();
    // 每 30s 拉一次健康分兜底（防止 SSE 通道只送 event 不送 health）
    setInterval(function () {
      if (paused) return;
      fetchHealth();
    }, 30000);
    // 每 5s 拉一次采集器心跳（采集器自身 5s tick）
    setInterval(function () {
      if (paused) return;
      fetchCollectorHealth();
    }, 5000);
  }
  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', boot);
  } else {
    boot();
  }
})();
