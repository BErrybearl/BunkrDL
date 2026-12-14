/*!
 * BunkrDL 轻量 WebUI —— 零构建原生前端。
 *
 * 性能要点：
 * 1. 轮询只取 /api/state（增量事件），文件表按页渲染，DOM 最多 50–200 行；
 * 2. 收到 snapshot.active 时直接改当前页可见行的进度，不重新请求相册详情；
 * 3. 只有首次打开、用户操作（markDirty）、当前相册事件或 30 秒兜底才拉详情。
 */
(function () {
  'use strict';

  // ---------------- 常量 ----------------
  const STATUS_TEXT = {
    pending: '待下载',
    downloading: '下载中',
    done: '已完成',
    failed: '失败',
    exported: '链接已生成',
    skipped: '已跳过'
  };
  const KIND_TEXT = { image: '图片', video: '视频', other: '其他' };
  const FILTERS = [
    { key: 'all', label: '全部' },
    { key: 'unfinished', label: '未完成' },
    { key: 'image', label: '图片' },
    { key: 'video', label: '视频' },
    { key: 'failed', label: '失败' },
    { key: 'exported', label: '链接已生成' },
    { key: 'done', label: '已完成' },
    { key: 'skipped', label: '已跳过' }
  ];
  const SORT_KEYS = ['name', 'size', 'status'];
  const SORT_LABELS = { name: '名称', size: '大小', status: '状态' };
  const PAGE_SIZES = [50, 100, 200];
  const EVENT_RELOAD = new Set(['started', 'done', 'failed', 'link', 'cancelled']);
  const DETAIL_TTL = 30000;
  const POLL_BUSY = 1000;
  const POLL_IDLE = 3000;
  const SEARCH_DELAY = 200;
  const NOTICE_TTL = 5000;
  const PAUSE_TEXT = {
    user: '手动暂停',
    restart: '重启后等待继续',
    failures: '连续失败',
    challenge: '网站要求人机验证',
    ratelimit: '被网站连续限速，已暂停'
  };

  const state = {
    booted: false,
    stopping: false,
    polling: false,
    pollTimer: 0,
    snapshot: null,
    since: 0,
    albums: [],
    albumId: null,
    album: null,
    page: 1,
    pageSize: 100,
    filter: 'all',
    q: '',
    sort: '',
    dir: 1,
    chosen: new Set(),
    selectAllMatching: false,
    selectionVersion: 0,
    dirty: false,
    pendingReload: false,
    lastDetailAt: 0,
    detailToken: 0,
    filterTotals: {},
    latestFailure: null,
    failureUntil: 0,
    adding: false,
    folderTouched: false,
    cooldownUntil: { image: 0, video: 0 },
    cooldownStart: { image: 0, video: 0 },
    albumKey: '',
    chipKey: '',
    noticeKind: '',
    noticeSource: '',
    refreshQueued: false,
    reasonFilter: '',
    bannerDismissedFailures: 0,
    activeKey: '',
    gateUntil: 0,
    gateStart: 0
  };

  const rowCache = new Map();
  const albumCache = new Map();
  const activeCards = new Map();
  let searchTimer = 0;
  let noticeTimer = 0;
  let emptyRowNode = null;
  // 上一轮的活跃行与已同步的选择版本：避免每秒对全表行强制重排。
  let activeRowIds = new Set();
  let selectionSynced = -1;

  // ---------------- 通用工具 ----------------
  function $(id) {
    return document.getElementById(id);
  }

  function el(tag, text, className) {
    const node = document.createElement(tag);
    if (text !== undefined && text !== null) node.textContent = String(text);
    if (className) node.className = className;
    return node;
  }

  function buttonEl(text, onClick, className) {
    const node = el('button', text, className);
    node.type = 'button';
    node.addEventListener('click', onClick);
    return node;
  }

  function formatBytes(value) {
    if (value === null || value === undefined || !Number.isFinite(Number(value))) return '未知';
    let size = Number(value);
    const units = ['B', 'KB', 'MB', 'GB', 'TB'];
    let index = 0;
    while (size >= 1024 && index < units.length - 1) {
      size /= 1024;
      index += 1;
    }
    return (index ? size.toFixed(1) : String(Math.round(size))) + ' ' + units[index];
  }

  function formatPct(part, total) {
    if (!total) return 0;
    return Math.min(100, Math.max(0, Math.round((Number(part) || 0) * 100 / total)));
  }

  function formatClock(seconds) {
    const date = new Date(seconds * 1000);
    return String(date.getHours()).padStart(2, '0') + ':' + String(date.getMinutes()).padStart(2, '0');
  }

  function remainMinutes(file) {
    if (!file || !file.link_expires) return 0;
    // 先换算成分钟再向上取整，避免出现 1.5166666 分钟这类长小数。
    return Math.max(0, Math.ceil((file.link_expires - Date.now() / 1000) / 60));
  }

  function validLink(file) {
    return !!(file && file.download_url && file.link_expires && file.link_expires > Date.now() / 1000);
  }

  function firstLine(text) {
    return String(text || '').split('\n')[0].trim();
  }

  function errorText(error) {
    const message = ((error && error.message) || '').trim();
    if (!message || /failed to fetch|networkerror|load failed|fetch failed/i.test(message)) {
      return '无法连接到本机服务，请确认程序仍在运行';
    }
    return message;
  }

  function notify(text, kind, opts) {
    const box = $('notice');
    if (!box) return;
    const value = text || '';
    const textNode = $('notice-text');
    if (textNode) textNode.textContent = value;
    else box.textContent = value;
    box.hidden = !value;
    box.className = 'notice' + (kind ? ' notice-' + kind : '');
    state.noticeKind = value ? (kind || 'info') : '';
    state.noticeSource = value && opts && opts.source ? opts.source : '';
    clearTimeout(noticeTimer);
    noticeTimer = 0;
    // 普通信息 5 秒后自动消失；错误与警告保留到用户关闭或对应状态恢复。
    if (value && (!kind || kind === 'info')) {
      noticeTimer = setTimeout(clearNotice, NOTICE_TTL);
      if (noticeTimer && typeof noticeTimer.unref === 'function') noticeTimer.unref();
    }
  }

  function clearNotice() {
    clearTimeout(noticeTimer);
    noticeTimer = 0;
    const box = $('notice');
    if (!box) return;
    const textNode = $('notice-text');
    if (textNode) textNode.textContent = '';
    else box.textContent = '';
    box.hidden = true;
    box.className = 'notice';
    state.noticeKind = '';
    state.noticeSource = '';
  }

  async function guard(fn) {
    // 服务已确认停止后，页面上的旧按钮不再发请求，避免反复弹出同样的错误。
    if (state.stopping) return undefined;
    try {
      return await fn();
    } catch (error) {
      notify(errorText(error), 'error');
      return undefined;
    }
  }

  async function copyText(text, okText) {
    try {
      if (!navigator.clipboard || !navigator.clipboard.writeText) throw new Error('no-clipboard');
      await navigator.clipboard.writeText(text);
      notify(okText || '已复制');
    } catch (error) {
      const area = $('copy-fallback');
      if (!area) {
        notify('无法自动复制，请手动复制', 'error');
        return;
      }
      area.hidden = false;
      area.value = text;
      area.focus();
      area.select();
      notify('无法自动复制，请全选文本框中的内容后复制', 'warn');
    }
  }

  // ---------------- API ----------------
  async function api(path, body) {
    const options = body === undefined ? {} : {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body)
    };
    const response = await fetch('/api/' + path, options);
    let data = null;
    try {
      data = await response.json();
    } catch (error) {
      data = null;
    }
    if (!response.ok) {
      const failure = new Error((data && data.error) || '请求失败（' + response.status + '）');
      failure.status = response.status;
      throw failure;
    }
    return data || {};
  }

  function albumPath(id, op) {
    return 'albums/' + encodeURIComponent(id) + (op ? '/' + op : '');
  }

  function detailQuery(page, pageSize, filter, q, sort, dir, reason) {
    const parts = [
      'page=' + page,
      'page_size=' + pageSize,
      'filter=' + encodeURIComponent(filter || 'all'),
      'q=' + encodeURIComponent(q || ''),
      'sort=' + encodeURIComponent(sort || ''),
      'dir=' + (dir < 0 ? -1 : 1)
    ];
    if (reason) parts.push('reason=' + encodeURIComponent(reason));
    return parts.join('&');
  }

  function markDirty() {
    state.dirty = true;
  }

  // ---------------- 轮询 ----------------
  // 有活跃/排队任务时 1 秒一轮，空闲时 3 秒一轮。
  function pollDelay() {
    const snap = state.snapshot;
    const hot = !!(snap && ((snap.active || []).length || snap.queued || snap.stopping));
    return hot ? POLL_BUSY : POLL_IDLE;
  }

  async function refresh() {
    if (state.stopping) return;
    // 正在轮询时不能丢帧：记下请求，本轮结束后立刻再拉一次。
    if (state.polling) {
      state.refreshQueued = true;
      return;
    }
    do {
      state.refreshQueued = false;
      state.polling = true;
      try {
        await refreshOnce();
      } finally {
        state.polling = false;
      }
    } while (state.refreshQueued && !state.stopping);
  }

  async function refreshOnce() {
    const data = await api('state?since=' + state.since);
    if (data.snapshot) state.snapshot = data.snapshot;
    if (typeof data.next === 'number') state.since = data.next;
    state.albums = data.albums || [];
    applyEvents(data.events || []);
    // 服务已恢复：轮询错误提示不再留在页面上。
    if (state.noticeSource === 'poll') clearNotice();
    renderTop();
    renderAlbums();
    await maybeReloadDetail();
  }

  function schedulePoll() {
    clearTimeout(state.pollTimer);
    if (state.stopping) return;
    state.pollTimer = setTimeout(pollOnce, pollDelay());
  }

  async function pollOnce() {
    try {
      await refresh();
    } catch (error) {
      notify(errorText(error), 'error', { source: 'poll' });
    }
    schedulePoll();
  }

  function startPolling() {
    if (state.stopping) return;
    clearTimeout(state.pollTimer);
    pollOnce();
  }

  let keepaliveSource = null;

  function startKeepalive() {
    if (typeof EventSource !== 'function' || keepaliveSource) return;
    try {
      keepaliveSource = new EventSource('/api/keepalive');
    } catch {
      keepaliveSource = null;
      return;
    }
    window.addEventListener('pagehide', stopKeepalive);
  }

  function stopKeepalive() {
    if (keepaliveSource) {
      try { keepaliveSource.close(); } catch {}
      keepaliveSource = null;
    }
  }

  function stopPolling() {
    clearTimeout(state.pollTimer);
    state.pollTimer = 0;
    stopKeepalive();
  }

  function applyEvents(events) {
    for (const event of events) {
      if (!event) continue;
      if (event.type === 'failed' && Date.now() / 1000 - (event.time || 0) < 6) {
        state.latestFailure = event;
        state.failureUntil = ((event.time || 0) + 6) * 1000;
      }
      // 当前相册的状态变化才需要重拉详情；其他相册的事件只影响左栏摘要。
      if (state.albumId && event.album_id === state.albumId && EVENT_RELOAD.has(event.type)) {
        state.pendingReload = true;
      }
    }
  }

  async function maybeReloadDetail() {
    if (!state.albumId || state.stopping) return;
    const byEvent = state.pendingReload;
    state.pendingReload = false;
    const stale = Date.now() - state.lastDetailAt > DETAIL_TTL;
    if (!state.album || state.dirty || byEvent || stale) {
      await loadAlbum(state.dirty ? 'dirty' : byEvent ? 'events' : 'stale');
      return;
    }
    // 关键：不重拉详情，只用 snapshot.active 局部刷新当前页进度。
    applyActiveProgress();
  }

  function activeForAlbum() {
    const map = new Map();
    const active = (state.snapshot && state.snapshot.active) || [];
    for (const item of active) {
      if (item.album_id === state.albumId) map.set(item.file_id, item);
    }
    return map;
  }

  function applyActiveProgress() {
    const map = activeForAlbum();
    // 本轮与上一轮都没有活跃进度：什么也没变，直接早退。
    if (!map.size && !activeRowIds.size) return;
    // 只碰真的变了的行：新出现的活跃行，以及刚刚结束活跃的行。
    const touched = new Set(activeRowIds);
    for (const fileId of map.keys()) touched.add(fileId);
    activeRowIds = new Set(map.keys());
    for (const fileId of touched) {
      const entry = rowCache.get(fileId);
      if (entry) updateProgress(entry, map.get(fileId) || null);
    }
  }

  // ---------------- 顶栏 ----------------
  function totalFailed() {
    return (state.albums || []).reduce((sum, album) => sum + (album.failed || 0), 0);
  }

  function renderTop() {
    const snap = state.snapshot;
    if (!snap) return;
    const active = snap.active || [];
    $('active-count').textContent = String(active.length);
    $('queued-count').textContent = String(snap.queued || 0);
    $('failed-count').textContent = String(totalFailed());
    $('speed').textContent = formatBytes(snap.speed || 0) + '/秒';
    renderActiveCards(active);
    renderCooldown(snap);
    renderQuickConcurrency(snap);
    renderPause(snap, active);
    renderBanner(snap, active);
    renderHostHealth(snap);
  }

  function buildActiveCard() {
    const card = el('div', undefined, 'active-card');
    card.tabIndex = 0;
    card.setAttribute('role', 'button');
    const head = el('div', undefined, 'card-head');
    const name = el('strong', undefined, 'card-name');
    const laneTag = el('span', undefined, 'lane-tag');
    head.append(name, laneTag);
    const bar = document.createElement('progress');
    bar.max = 100;
    const meta = el('span', undefined, 'card-meta');
    card.append(head, bar, meta);
    const entry = { card, name, laneTag, bar, meta, item: null };
    const open = () => {
      if (entry.item) guard(() => openAlbum(entry.item.album_id));
    };
    card.addEventListener('click', open);
    card.addEventListener('keydown', event => {
      if (event.key === 'Enter' || event.key === ' ') {
        event.preventDefault();
        open();
      }
    });
    return entry;
  }

  function updateActiveCard(entry, item) {
    entry.item = item;
    const label = item.name || item.file_id;
    entry.name.textContent = label;
    entry.name.title = item.name || '';
    entry.laneTag.textContent = item.lane === 'video' ? '视频' : '图片';
    entry.card.setAttribute('aria-label', '打开 ' + label + ' 所在相册');
    if (item.total) {
      const pct = formatPct(item.bytes, item.total);
      entry.bar.hidden = false;
      entry.bar.value = pct;
      entry.meta.textContent = pct + '% · ' + formatBytes(item.speed || 0) + '/秒';
    } else {
      const stage = item.action === 'link' ? '正在获取下载链接' : '正在连接…';
      entry.bar.hidden = true;
      entry.meta.textContent = stage + ' · ' + formatBytes(item.speed || 0) + '/秒';
    }
  }

  // 按 work_id 复用卡片节点：每秒轮询只改文字与进度，不再销毁键盘焦点。
  function renderActiveCards(active) {
    const panel = $('active-panel');
    panel.hidden = active.length === 0;
    $('active-total').textContent = active.length ? active.length + ' 个文件' : '';
    const box = $('active-list');
    if (!active.length) {
      box.replaceChildren();
      activeCards.clear();
      state.activeKey = '';
      return;
    }
    const shown = active.slice(0, 4);
    const ids = shown.map(item => String(item.work_id === undefined ? item.file_id : item.work_id));
    const extra = active.length > 4 ? active.length - 4 : 0;
    const alive = new Set(ids);
    for (const id of [...activeCards.keys()]) {
      if (!alive.has(id)) activeCards.delete(id);
    }
    const nodes = [];
    shown.forEach((item, index) => {
      let entry = activeCards.get(ids[index]);
      if (!entry) {
        entry = buildActiveCard();
        activeCards.set(ids[index], entry);
      }
      updateActiveCard(entry, item);
      nodes.push(entry.card);
    });
    if (extra) nodes.push(el('span', '+' + extra + ' 个', 'card-more'));
    const key = ids.join('\u0001') + '|' + extra;
    if (key !== state.activeKey || box.children.length !== nodes.length) {
      state.activeKey = key;
      box.replaceChildren(...nodes);
    }
  }

  function renderCooldown(snap) {
    const now = Date.now() / 1000;
    const laneNote = ['image', 'video'].map(lane => {
      const laneData = (snap.lanes && snap.lanes[lane]) || { setting: 0, effective: 0 };
      return (lane === 'image' ? '图片' : '视频') + ' 设置 ' + laneData.setting + ' · 当前限为 ' + laneData.effective;
    }).join(' · ');
    const bar = $('cooldown-bar');
    const gate = snap.gate && typeof snap.gate === 'object' ? snap.gate : null;
    const gateUntil = gate ? Number(gate.until) || 0 : 0;
    const gateCooling = !!(gate && gate.cooling && gateUntil > now);
    if (gate && (gateCooling || gate.probe)) {
      // 服务端 gate 优先：冷却进度用 started_at → until 计算，不再靠前端猜起点。
      const streak = Number(gate.streak) || 0;
      const streakMax = Number(gate.pause_after || snap.ratelimit_pause_after || 0);
      const streakText = streak
        ? '已连续限速 ' + streak + (streakMax > 0 ? '/' + streakMax : '') + ' 次'
        : '';
      if (gateCooling) {
        if (gateUntil !== state.gateUntil) {
          state.gateUntil = gateUntil;
          state.gateStart = Number(gate.started_at) || now;
        }
        const left = Math.max(0, Math.ceil(gateUntil - now));
        const span = Math.max(1, gateUntil - (state.gateStart || now));
        $('cooldown-text').textContent = '限速冷却至 ' + formatClock(gateUntil) + '（剩 ' + left + ' 秒）';
        bar.hidden = false;
        bar.max = 100;
        bar.value = Math.min(100, Math.max(0, Math.round(100 * (1 - left / span))));
      } else {
        state.gateUntil = 0;
        state.gateStart = 0;
        $('cooldown-text').textContent = '试探中（单文件测试恢复）';
        bar.hidden = true;
      }
      $('cooldown-note').textContent = [streakText, laneNote].filter(Boolean).join(' · ');
      return;
    }
    state.gateUntil = 0;
    state.gateStart = 0;
    const cooling = [];
    for (const lane of ['image', 'video']) {
      const laneData = (snap.lanes && snap.lanes[lane]) || { setting: 0, effective: 0, cooldown_until: 0 };
      const until = laneData.cooldown_until || 0;
      if (until > now) {
        // 只在冷却窗口变化时记起点；每秒轮询都重置起点会让进度条恒为 0%。
        if (until !== state.cooldownUntil[lane]) {
          state.cooldownUntil[lane] = until;
          state.cooldownStart[lane] = now;
        }
        cooling.push({ lane, until, left: Math.ceil(until - now), total: Math.max(1, until - state.cooldownStart[lane]) });
      } else {
        state.cooldownUntil[lane] = 0;
        state.cooldownStart[lane] = 0;
      }
    }
    if (!cooling.length) {
      $('cooldown-text').textContent = '正常';
      $('cooldown-note').textContent = laneNote;
      bar.hidden = true;
      return;
    }
    const end = Math.max(...cooling.map(item => item.until));
    const left = Math.max(...cooling.map(item => item.left));
    const span = Math.max(...cooling.map(item => item.total));
    const lanes = cooling.map(item => (item.lane === 'image' ? '图片' : '视频')).join('、');
    $('cooldown-text').textContent = '冷却至 ' + formatClock(end) + '（剩 ' + left + ' 秒）';
    $('cooldown-note').textContent = lanes + '限速 · ' + laneNote;
    bar.hidden = false;
    bar.max = 100;
    bar.value = Math.min(100, Math.max(0, Math.round(100 * (1 - left / span))));
  }

  function isAutoPause(snap) {
    return ['failures', 'challenge', 'ratelimit'].includes(snap.pause_kind);
  }

  function renderPause(snap, active) {
    const waiting = !!(snap.stopping || (snap.paused && active.length));
    const button = $('pause');
    button.textContent = waiting ? '正在暂停…' : snap.paused ? '继续' : '暂停全部';
    button.disabled = waiting || state.stopping;
    // 自动暂停标红提醒先排查问题；手动暂停与重启等待用主色突出“继续”这个主动作。
    if (snap.paused) button.className = isAutoPause(snap) ? 'btn btn-danger' : 'btn btn-primary';
    else button.className = 'btn';
  }

  // 顶栏并发快捷选择：与快照里的通道设置保持同步，改完立刻生效。
  function renderQuickConcurrency(snap) {
    const lanes = snap.lanes || {};
    for (const lane of ['image', 'video']) {
      const select = $(lane === 'image' ? 'quick-image-concurrency' : 'quick-video-concurrency');
      if (!select) continue;
      select.disabled = !!state.stopping;
      const setting = (lanes[lane] || {}).setting;
      if (document.activeElement !== select && setting !== undefined && setting !== null) {
        select.value = String(setting);
      }
    }
  }

  async function changeConcurrency(lane, value) {
    if (lane !== 'image' && lane !== 'video') return;
    const limit = lane === 'image' ? 6 : 3;
    const number = Number(value);
    if (!Number.isInteger(number) || number < 1 || number > limit) return;
    await api('queue/concurrency', { lane: lane, value: number });
    notify((lane === 'image' ? '图片' : '视频') + '同时下载数已设为 ' + number);
    markDirty();
    await refresh();
  }

  function renderBanner(snap, active) {
    const waiting = !!(snap.stopping || (snap.paused && active.length));
    const persistent = !!snap.paused;
    const transient = !!(state.latestFailure && Date.now() < state.failureUntil);
    const failures = totalFailed();
    if (!failures) state.bannerDismissedFailures = 0;
    const failuresDismissed = failures > 0 && state.bannerDismissedFailures === failures;
    const showFailures = failures > 0 && !failuresDismissed;
    const banner = $('banner');
    banner.hidden = !persistent && !transient && !showFailures;
    $('show-failed').hidden = !failures;
    // 只有可被忽略的横幅才显示“忽略”：失败提示、临时失败、队列为空的自动暂停。
    const canDismiss = !banner.hidden && (
      (!persistent && (showFailures || transient))
      || (persistent && isAutoPause(snap) && !active.length && !snap.queued)
    );
    $('banner-dismiss').hidden = !canDismiss;
    banner.className = 'banner' + (persistent ? (isAutoPause(snap) ? ' banner-auto' : ' banner-manual') : ' banner-failure');
    let text = '';
    if (persistent) {
      const reason = (snap.pause_kind === 'user' ? '' : snap.pause_reason)
        || PAUSE_TEXT[snap.pause_kind] || '等待继续';
      text = (waiting ? '正在暂停… ' : '已暂停：') + reason;
    } else if (transient) {
      const action = state.latestFailure.action === 'link' ? '生成下载链接失败，继续处理下一个' : '下载失败，继续处理下一个';
      text = action + '：' + (state.latestFailure.message || '请稍后重试');
    } else if (showFailures) {
      text = '有 ' + failures + ' 个文件失败';
    }
    $('banner-text').textContent = text;
  }

  // 忽略横幅：自动暂停提示交给后端消掉；失败数量未变时只在本地隐藏。
  async function dismissBanner() {
    const snap = state.snapshot;
    if (snap && snap.paused && isAutoPause(snap) && !(snap.active || []).length && !snap.queued) {
      const data = await api('queue/dismiss-pause', {});
      notify((data && data.message) || '已忽略自动暂停提示');
      markDirty();
      await refresh();
      return;
    }
    state.bannerDismissedFailures = totalFailed();
    state.latestFailure = null;
    state.failureUntil = 0;
    renderTop();
  }

  // 兼容两种后端形态：数组，或 {host: 剩余秒数} 的映射。
  function hostHealthRows(snap) {
    const raw = snap && snap.host_health;
    if (!raw) return [];
    let items = [];
    if (Array.isArray(raw)) items = raw;
    else if (Array.isArray(raw.hosts)) items = raw.hosts;
    else if (Array.isArray(raw.dead)) items = raw.dead;
    else if (typeof raw === 'object') {
      items = Object.keys(raw).map(host => ({ host, value: raw[host] }));
    }
    const now = Date.now() / 1000;
    const rows = [];
    for (const item of items) {
      if (!item) continue;
      if (typeof item === 'string') {
        rows.push({ host: item, left: 0 });
        continue;
      }
      const host = item.host || item.name || '';
      if (!host || item.dead === false || item.healthy) continue;
      const source = item.value === undefined ? item : (item.value && typeof item.value === 'object' ? item.value : item);
      let left = Number(source.remaining === undefined ? undefined : source.remaining);
      if (!Number.isFinite(left)) left = Number(source.remaining_seconds);
      if (!Number.isFinite(left)) left = Number(source.seconds_left);
      if (!Number.isFinite(left)) left = Number(source.seconds);
      if (!Number.isFinite(left)) left = Number(source);
      if (!Number.isFinite(left) && typeof item.value === 'number') left = item.value;
      if (!Number.isFinite(left)) {
        const until = Number(source.until || source.dead_until || 0);
        left = until > 0 ? until - now : 0;
      }
      left = Math.max(0, Math.ceil(left || 0));
      rows.push({ host, left });
    }
    return rows;
  }

  function renderHostHealth(snap) {
    const box = $('host-health');
    if (!box) return;
    const rows = hostHealthRows(snap);
    box.hidden = rows.length === 0;
    if (!rows.length) {
      $('host-health-text').textContent = '';
      return;
    }
    const parts = rows.slice(0, 5).map(row => row.host + (row.left > 0 ? '（剩 ' + row.left + ' 秒）' : ''));
    $('host-health-text').textContent = 'CDN 节点无响应：' + parts.join('、') + '；已暂时跳过这些节点';
  }

  async function clearHostHealth() {
    const data = await api('hosts/clear', {});
    notify((data && data.message) || '已清除无响应节点，将立即重连');
    markDirty();
    await refresh();
  }

  // ---------------- 左栏相册 ----------------
  function albumNode(album) {
    const row = el('div', undefined, 'album-row');
    const title = buttonEl(album.title, () => guard(() => openAlbum(album.id)), 'album-title');
    const meta = el('div', '', 'album-meta');
    const track = el('div', undefined, 'album-track');
    const fill = el('span', undefined, 'album-fill');
    track.append(fill);
    const menu = document.createElement('details');
    menu.className = 'menu';
    const summary = el('summary', '⋯', 'menu-toggle');
    summary.setAttribute('aria-label', '相册「' + album.title + '」的更多操作');
    const body = el('div', undefined, 'menu-body');
    body.append(
      buttonEl('刷新相册', () => guard(() => refreshAlbum(album.id, album.title)), 'menu-item'),
      buttonEl('打开下载文件夹', () => guard(() => api(albumPath(album.id, 'open-folder'), {})), 'menu-item'),
      buttonEl('从列表移除', () => guard(() => removeAlbum(album.id)), 'menu-item'),
      buttonEl('清除这个相册的记录…', () => guard(() => purgeAlbum(album.id, album.title, album.total)), 'menu-item menu-danger')
    );
    menu.append(summary, body);
    row.append(title, meta, track, menu);
    return { row, title, meta, fill };
  }

  function renderAlbums() {
    const box = $('album-list');
    if (!box) return;
    const albums = state.albums || [];
    const key = state.albumId + '|' + albums.map(album => [
      album.id, album.title, album.percent, album.status, album.failed, album.queued
    ].join('\u0001')).join('\u0002');
    if (key === state.albumKey) return;
    state.albumKey = key;
    const alive = new Set(albums.map(album => album.id));
    for (const id of [...albumCache.keys()]) {
      if (!alive.has(id)) albumCache.delete(id);
    }
    if (!albums.length) {
      box.replaceChildren(el('p', '还没有相册。粘贴相册链接或单文件链接，点“添加”开始。', 'side-empty'));
      return;
    }
    const nodes = [];
    for (const album of albums) {
      let entry = albumCache.get(album.id);
      if (!entry) {
        entry = albumNode(album);
        albumCache.set(album.id, entry);
      }
      entry.title.textContent = album.title;
      entry.meta.textContent = album.percent + '% · ' + album.status + ' · 失败 ' + album.failed + ' · 排队 ' + album.queued;
      entry.fill.style.width = Math.max(0, Math.min(100, album.percent)) + '%';
      entry.row.className = 'album-row' + (album.id === state.albumId ? ' current' : '');
      nodes.push(entry.row);
    }
    box.replaceChildren(...nodes);
  }

  async function refreshAlbum(id, title) {
    const data = await api(albumPath(id, 'refresh'), {});
    notify('相册「' + (data.title || title || id) + '」共 ' + data.total + ' 个文件，新增 ' + data.added + ' 个');
    if (state.albumId === id) markDirty();
    await refresh();
  }

  async function removeAlbum(id) {
    const data = await api(albumPath(id, 'remove'), {});
    if (state.albumId === id) {
      resetAlbum();
      setPane('guide');
    }
    notify(data.message || '已从列表移除，保留文件与记录');
    markDirty();
    await refresh();
  }

  async function purgeAlbum(id, title, total) {
    const countLine = total === undefined ? '' : '\n将清除 ' + total + ' 个文件的记录。';
    if (!window.confirm('清除相册「' + title + '」的全部记录？' + countLine + '\n只清除记录，不会删除磁盘上已下载的文件。')) return;
    const data = await api(albumPath(id, 'purge'), {});
    if (state.albumId === id) {
      resetAlbum();
      setPane('guide');
    }
    notify(data.message || '已清除 ' + (data.deleted || 0) + ' 条记录');
    markDirty();
    await refresh();
  }

  // ---------------- 相册详情 ----------------
  async function openAlbum(id) {
    if (!id) return;
    state.detailToken += 1;
    state.albumId = id;
    state.album = null;
    state.page = 1;
    state.filter = 'all';
    state.q = '';
    state.sort = '';
    state.dir = 1;
    state.reasonFilter = '';
    state.filterTotals = {};
    state.chipKey = '';
    state.pendingReload = false;
    state.dirty = false;
    state.folderTouched = false;
    rowCache.clear();
    clearSelection();
    // 切相册时清掉上一本的检查结果与内联红字残留。
    const checkResult = $('check-result');
    if (checkResult) checkResult.textContent = '';
    const checkBox = $('check-box');
    if (checkBox) checkBox.hidden = true;
    const fallback = $('copy-fallback');
    if (fallback) {
      fallback.hidden = true;
      fallback.value = '';
    }
    const search = $('search');
    if (search) search.value = '';
    setPane('loading');
    syncHash(id);
    renderAlbums();
    await loadAlbum('open');
  }

  function resetAlbum() {
    state.detailToken += 1;
    state.albumId = null;
    state.album = null;
    state.pendingReload = false;
    state.reasonFilter = '';
    rowCache.clear();
    clearSelection();
    const body = $('files');
    if (body) body.replaceChildren();
    const checkResult = $('check-result');
    if (checkResult) checkResult.textContent = '';
    const checkBox = $('check-box');
    if (checkBox) checkBox.hidden = true;
    const fallback = $('copy-fallback');
    if (fallback) {
      fallback.hidden = true;
      fallback.value = '';
    }
    if (String(location.hash || '').indexOf('#a=') === 0) {
      history.replaceState(null, '', location.pathname);
    }
  }

  function syncHash(id) {
    history.replaceState(null, '', '#a=' + encodeURIComponent(id));
  }

  async function loadAlbum(reason) {
    if (!state.albumId) return;
    const id = state.albumId;
    const token = ++state.detailToken;
    const query = detailQuery(state.page, state.pageSize, state.filter, state.q, state.sort, state.dir, state.reasonFilter);
    let data;
    try {
      data = await api(albumPath(id) + '?' + query);
    } catch (error) {
      if (token === state.detailToken && id === state.albumId) {
        if (!state.album) setPane('error', errorText(error));
        else notify('读取相册详情失败：' + errorText(error), 'error');
      }
      return;
    }
    if (token !== state.detailToken || id !== state.albumId || !data || data.album_id !== id) return;
    state.album = data;
    state.page = data.page || state.page;
    if (typeof data.page_size === 'number' && PAGE_SIZES.includes(data.page_size)) {
      state.pageSize = data.page_size;
    }
    state.lastDetailAt = Date.now();
    state.dirty = false;
    state.filterTotals[state.filter + '|' + state.q] = data.total_filtered;
    renderDetail(reason);
  }

  function renderDetail() {
    if (!state.album) return;
    setPane('detail');
    renderAlbumHead();
    renderFilterChips();
    renderErrorSummary();
    renderFiles();
    renderPager();
    updateSortMarks();
  }

  function renderAlbumHead() {
    const album = state.album;
    const counts = album.counts || {};
    $('album-title').textContent = album.title;
    $('album-meta').textContent = '共 ' + album.total + ' 个文件 · 已完成 ' + (counts.done || 0)
      + ' · 失败 ' + (counts.failed || 0) + ' · ' + (album.percent || 0) + '%';
    $('album-progress').value = album.percent || 0;
    const retry = $('retry-failed');
    retry.hidden = !counts.failed;
    retry.textContent = '重试失败的 (' + (counts.failed || 0) + ')';
    const folder = $('folder-input');
    if (folder && !state.folderTouched && document.activeElement !== folder) folder.value = album.folder || '';
    const link = $('album-url');
    if (link) {
      if (album.url) {
        link.href = album.url;
        link.textContent = '原始相册页';
      } else {
        link.removeAttribute('href');
        link.textContent = '';
      }
    }
  }

  function countFor(filter) {
    const album = state.album;
    if (!album) return undefined;
    const counts = album.counts || {};
    if (filter === 'all') return album.total || 0;
    if (filter === 'unfinished') {
      return (counts.pending || 0) + (counts.downloading || 0) + (counts.failed || 0) + (counts.exported || 0);
    }
    if (filter === 'image' || filter === 'video') {
      // 没有搜索词时直接用后端统计的图片/视频数量，不再显示“—”。
      const kinds = album.kind_counts;
      if (!state.q && kinds) {
        const total = Number(kinds[filter]);
        if (Number.isFinite(total)) return total;
      }
      return state.filterTotals[filter + '|' + state.q];
    }
    return counts[filter] || 0;
  }

  // 失败原因汇总条：一眼看出是本地网络问题还是某个 CDN 节点故障。
  function renderErrorSummary() {
    const box = $('error-summary');
    if (!box) return;
    const list = $('error-summary-list');
    const album = state.album;
    const rows = (album && album.error_summary) || [];
    const allowed = ['all', 'failed', 'unfinished'].includes(state.filter);
    const visible = allowed && (rows.length > 0 || !!state.reasonFilter);
    if (!visible) {
      box.hidden = true;
      if (list) list.replaceChildren();
      return;
    }
    box.hidden = false;
    if (!list) return;
    const nodes = rows.slice(0, 5).map(row => {
      const active = state.reasonFilter === row.reason;
      const chip = el('button', undefined, 'error-chip' + (active ? ' error-chip-active' : ''));
      chip.type = 'button';
      chip.title = active ? '再次点击取消原因筛选' : '只看这个原因并切到“失败”筛选';
      chip.setAttribute('aria-pressed', active ? 'true' : 'false');
      chip.append(el('span', row.reason, 'error-chip-reason'),
                  el('span', '× ' + (row.count || 0), 'error-chip-count'));
      chip.addEventListener('click', () => guard(() => setReasonFilter(row.reason)));
      return chip;
    });
    // 筛选后后端可能不再返回该原因行，补一个明确的取消入口。
    if (state.reasonFilter && !rows.some(row => row.reason === state.reasonFilter)) {
      const clear = el('button', '清除原因筛选', 'error-chip error-chip-active');
      clear.type = 'button';
      clear.title = '取消原因筛选，显示全部失败文件';
      clear.addEventListener('click', () => guard(() => setReasonFilter(state.reasonFilter)));
      nodes.push(clear);
    }
    list.replaceChildren(...nodes);
  }

  async function setReasonFilter(reason) {
    if (!reason) return;
    state.reasonFilter = state.reasonFilter === reason ? '' : reason;
    state.filter = 'failed';
    state.page = 1;
    state.chipKey = '';
    clearSelection();
    renderErrorSummary();
    await loadAlbum('reason');
  }

  function renderFilterChips() {
    const box = $('filter-chips');
    if (!box) return;
    const key = FILTERS.map(item => item.key + ':' + String(countFor(item.key)) + ':' + (state.filter === item.key)).join('|');
    if (key === state.chipKey) return;
    state.chipKey = key;
    const nodes = FILTERS.map(item => {
      const active = state.filter === item.key;
      const chip = el('button', undefined, 'chip' + (active ? ' chip-active' : ''));
      chip.type = 'button';
      chip.dataset.filter = item.key;
      chip.setAttribute('aria-pressed', active ? 'true' : 'false');
      chip.append(el('span', item.label, 'chip-label'));
      const count = countFor(item.key);
      chip.append(el('span', count === undefined ? '—' : String(count), 'chip-count'));
      chip.addEventListener('click', () => guard(() => setFilter(item.key)));
      return chip;
    });
    box.replaceChildren(...nodes);
  }

  // ---------------- 文件表 ----------------
  function rowClass(file) {
    const parts = [];
    if (file.active) parts.push('row-active');
    else if (file.queued) parts.push('row-queued');
    if (state.chosen.has(file.file_id)) parts.push('row-chosen');
    return parts.join(' ');
  }

  // 排队中的文字要区分暂停、限速冷却与普通等待，避免看起来像“卡住不动”。
  function laneCooling(lane) {
    const snap = state.snapshot;
    if (!snap) return false;
    const until = snap.gate && Number(snap.gate.until) || 0;
    if (snap.gate && snap.gate.cooling && until > Date.now() / 1000) return true;
    const laneData = snap.lanes && snap.lanes[lane];
    return !!(laneData && Number(laneData.cooldown_until) > Date.now() / 1000);
  }

  function statusText(file) {
    if (file.active) {
      return file.progress && file.progress.action === 'link' ? '正在获取下载链接' : '下载中';
    }
    if (file.queued) {
      const snap = state.snapshot;
      if (snap && snap.paused) return '已暂停（排队中）';
      if (laneCooling(file.lane)) return '限速冷却中';
      return '等待处理';
    }
    if (file.status === 'failed') {
      return (file.last_error || '').includes('无法确认') ? '内容待确认' : '失败';
    }
    if (file.status === 'exported') {
      return validLink(file) ? '链接已生成 · 剩余 ' + remainMinutes(file) + ' 分钟' : '下载链接已过期，请重新获取';
    }
    return STATUS_TEXT[file.status] || file.status || '';
  }

  function buildRow(file) {
    const row = el('tr');
    row.dataset.fileId = file.file_id;

    const checkCell = el('td', undefined, 'col-check');
    const check = document.createElement('input');
    check.type = 'checkbox';
    check.addEventListener('change', () => {
      toggleChosen(file.file_id, check.checked);
    });
    checkCell.append(check);

    const name = el('td', file.name, 'col-name');
    const kind = el('td', KIND_TEXT[file.kind] || '其他', 'col-kind');
    const size = el('td', formatBytes(file.size), 'col-size');

    const progressCell = el('td', undefined, 'col-progress');
    const bar = document.createElement('progress');
    bar.max = 100;
    bar.hidden = true;
    const ptext = el('span', '—', 'progress-text');
    progressCell.append(bar, ptext);

    const statusCell = el('td', undefined, 'col-status');
    const stateLine = el('div', undefined, 'state-line');
    const badge = el('span', '', 'badge');
    badge.hidden = true;
    const label = el('span', '', 'state-label');
    stateLine.append(badge, label);
    const detail = el('div', '', 'state-detail');
    detail.hidden = true;

    const errorBox = document.createElement('details');
    errorBox.className = 'row-error';
    const errorSummary = el('summary', '查看完整错误');
    const errorText = el('div', '', 'row-error-text');
    const copyError = buttonEl('复制错误', () => guard(() => copyText(errorText.textContent, '已复制错误信息')), 'link-btn');
    errorBox.append(errorSummary, errorText, copyError);

    const actions = el('div', undefined, 'row-actions');
    const retry = buttonEl('重试本条', () => guard(() => retryOne(file.file_id)), 'link-btn');
    retry.hidden = true;
    const copy = buttonEl('复制链接', () => guard(() => {
      const current = rowCache.get(file.file_id);
      return copyLinks([current ? current.file : file]);
    }), 'link-btn');
    copy.hidden = true;
    actions.append(retry, copy);

    statusCell.append(stateLine, detail, errorBox, actions);
    row.append(checkCell, name, kind, size, progressCell, statusCell);
    const entry = {
      row, check, name, kind, size, bar, ptext, badge, label, detail,
      errorBox, errorText, retry, copy, file,
      stateKey: '', progressKey: ''
    };
    applyRow(entry, file);
    entry.progressKey = '';
    updateProgress(entry, file.progress || null);
    return entry;
  }

  function applyRow(entry, file) {
    const key = [
      file.name || '', file.kind || '', String(file.size), file.status || '',
      file.active ? '1' : '0', file.queued ? '1' : '0',
      validLink(file) ? String(remainMinutes(file)) : '0',
      file.last_error || ''
    ].join('\u0001');
    if (key !== entry.stateKey) {
      entry.stateKey = key;
      entry.name.textContent = file.name || '';
      entry.check.setAttribute('aria-label', '选择 ' + (file.name || '文件'));
      entry.kind.textContent = KIND_TEXT[file.kind] || '其他';
      entry.size.textContent = formatBytes(file.size);
      entry.check.disabled = !!file.active;
      entry.check.title = file.active ? '正在处理，请稍后或使用“暂停全部”' : file.queued ? '排队中：勾选后可取消排队' : '';
      entry.row.className = rowClass(file);
      const active = !!file.active;
      const failed = file.status === 'failed';
      // 排队中或正在处理的文件只显示当前动作，不再顶着旧错误红字。
      const showError = failed && !active && !file.queued;
      entry.badge.hidden = !(active || file.queued);
      entry.badge.textContent = active ? '处理中' : file.queued ? '排队中' : '';
      entry.badge.className = 'badge' + (active ? ' badge-run' : '');
      entry.label.textContent = statusText(file);
      entry.label.className = showError ? 'state-label error' : 'state-label';
      entry.detail.hidden = !showError;
      entry.detail.textContent = showError ? firstLine(file.last_error) : '';
      entry.detail.title = showError ? (file.last_error || '') : '';
      entry.errorBox.hidden = !showError;
      entry.errorText.textContent = showError ? (file.last_error || '') : '';
      entry.retry.hidden = !showError;
      entry.copy.hidden = !validLink(file);
    }
    // 红字消失时顺手收起错误详情，避免下次失败直接展开旧内容。
    if (!(file.status === 'failed' && !file.active && !file.queued)) entry.errorBox.open = false;
    entry.check.checked = state.selectAllMatching || state.chosen.has(file.file_id);
  }

  function syncRowSelection(entry) {
    entry.check.checked = state.selectAllMatching || state.chosen.has(entry.file.file_id);
    entry.row.className = rowClass(entry.file);
  }

  function updateProgress(entry, progress) {
    const key = progress
      ? [progress.action || '', Number(progress.bytes) || 0, Number(progress.total) || 0, Math.round(Number(progress.speed) || 0)].join('|')
      : '';
    if (entry.progressKey === key) return;
    entry.progressKey = key;
    if (progress && progress.total) {
      const value = formatPct(progress.bytes, progress.total);
      entry.bar.hidden = false;
      entry.bar.value = value;
      entry.ptext.textContent = value + '%' + (progress.speed ? ' · ' + formatBytes(progress.speed) + '/秒' : '');
      return;
    }
    entry.bar.hidden = true;
    if (progress) {
      const stage = progress.action === 'link' ? '正在获取下载链接' : '正在连接…';
      entry.ptext.textContent = stage + (progress.speed ? ' · ' + formatBytes(progress.speed) + '/秒' : '');
    } else {
      entry.ptext.textContent = entry.file.status === 'done' ? '完成' : '—';
    }
  }

  function renderFiles() {
    const album = state.album;
    if (!album) return;
    const files = album.files || [];
    const body = $('files');
    const scroller = $('files-scroll');
    const top = scroller ? scroller.scrollTop : 0;
    const activeMap = activeForAlbum();
    const alive = new Set(files.map(file => file.file_id));
    for (const id of [...rowCache.keys()]) {
      if (!alive.has(id)) rowCache.delete(id);
    }
    const nodes = [];
    for (const file of files) {
      let entry = rowCache.get(file.file_id);
      if (!entry) {
        entry = buildRow(file);
        rowCache.set(file.file_id, entry);
      } else {
        entry.file = file;
        applyRow(entry, file);
        updateProgress(entry, activeMap.get(file.file_id) || file.progress || null);
      }
      nodes.push(entry.row);
    }
    if (!nodes.length) {
      if (!emptyRowNode) {
        emptyRowNode = el('tr');
        const cell = el('td', '没有符合条件的文件', 'empty-cell');
        cell.colSpan = 6;
        emptyRowNode.append(cell);
      }
      body.replaceChildren(emptyRowNode);
    } else {
      body.replaceChildren(...nodes);
    }
    if (scroller) scroller.scrollTop = top;
    $('file-summary').textContent = '共 ' + (album.total || 0) + ' 个文件 · 当前筛选 ' + (album.total_filtered || 0) + ' 个';
    renderSelection();
    updateSortMarks();
  }

  function renderPager() {
    const album = state.album;
    if (!album) return;
    const pages = Math.max(1, album.pages || 1);
    const page = album.page || 1;
    $('page-info').textContent = '第 ' + page + ' / ' + pages + ' 页';
    $('page-first').disabled = page <= 1;
    $('page-prev').disabled = page <= 1;
    $('page-next').disabled = page >= pages;
    $('page-last').disabled = page >= pages;
    const jump = $('page-jump');
    if (jump) {
      jump.max = String(pages);
      if (jump.dataset) jump.dataset.pages = String(pages);
    }
    const sizeSelect = $('page-size');
    if (sizeSelect && document.activeElement !== sizeSelect) sizeSelect.value = String(state.pageSize);
  }

  // 页码跳转：只接受 1 到总页数的整数，越界时提示而不发请求。
  async function jumpToPage() {
    if (!state.album) return;
    const input = $('page-jump');
    const raw = String(input.value || '').trim();
    const pages = Math.max(1, state.album.pages || 1);
    const value = Number(raw);
    if (!raw || !Number.isInteger(value) || value < 1 || value > pages) {
      notify('请输入 1 至 ' + pages + ' 的页码', 'warn');
      input.focus();
      return;
    }
    input.value = '';
    await setPage(value);
  }

  function updateSortMarks() {
    for (const key of SORT_KEYS) {
      const node = $('sort-' + key);
      if (!node) continue;
      node.textContent = SORT_LABELS[key] + (state.sort === key ? (state.dir > 0 ? ' ↑' : ' ↓') : '');
      node.setAttribute('aria-label', '按' + SORT_LABELS[key] + '排序');
    }
  }

  // ---------------- 选择与批量操作 ----------------
  function selectablePageFiles() {
    return ((state.album && state.album.files) || []).filter(file => !file.active);
  }

  function bumpSelection() {
    state.selectionVersion += 1;
  }

  function selectPageAll(checked) {
    state.selectAllMatching = false;
    const list = selectablePageFiles();
    if (checked) list.forEach(file => state.chosen.add(file.file_id));
    else state.chosen.clear();
    bumpSelection();
    renderSelection();
  }

  function toggleChosen(fileId, checked) {
    if (state.selectAllMatching) {
      state.selectAllMatching = false;
      state.chosen = new Set(selectablePageFiles().map(file => file.file_id));
    }
    if (checked) state.chosen.add(fileId);
    else state.chosen.delete(fileId);
    bumpSelection();
    renderSelection();
  }

  function selectAllMatchingNow() {
    if (!state.album) return;
    if (state.selectAllMatching) {
      state.selectAllMatching = false;
      state.chosen.clear();
    } else {
      state.selectAllMatching = true;
      state.chosen.clear();
    }
    bumpSelection();
    renderSelection();
  }

  function clearSelection() {
    state.chosen.clear();
    state.selectAllMatching = false;
    bumpSelection();
    renderSelection();
  }

  function scopeBody() {
    if (state.selectAllMatching) {
      const matching = { filter: state.filter, q: state.q };
      // 失败原因筛选也属于“当前筛选”，否则跨页全选会作用于其他原因的失败文件。
      if (state.reasonFilter) matching.reason = state.reasonFilter;
      return { select_matching: matching };
    }
    return { file_ids: [...state.chosen] };
  }

  function renderSelection() {
    const album = state.album;
    const files = (album && album.files) || [];
    const selectable = files.filter(file => !file.active);
    const selectedOnPage = selectable.filter(file => state.chosen.has(file.file_id));
    const pageAll = selectable.length > 0 && selectedOnPage.length === selectable.length;
    const matching = state.selectAllMatching;
    const totalFiltered = album ? album.total_filtered || 0 : 0;
    const hasMore = !!album && totalFiltered > files.length;

    const header = $('select-page');
    if (header) {
      header.checked = matching || pageAll;
      header.indeterminate = !matching && selectedOnPage.length > 0 && !pageAll;
      header.disabled = !selectable.length && !matching;
      header.setAttribute('aria-label', '全选本页可勾选的文件');
    }

    // 只有选中集或跨页全选标志变了，才重写行 className（会触发重排）。
    if (selectionSynced !== state.selectionVersion) {
      selectionSynced = state.selectionVersion;
      for (const entry of rowCache.values()) syncRowSelection(entry);
    }

    const picked = matching ? totalFiltered : state.chosen.size;
    const selection = $('selection');
    selection.hidden = picked === 0;
    $('selected-count').textContent = matching
      ? '已选中当前筛选的全部 ' + picked + ' 个文件'
      : '已选 ' + picked + ' 个文件';

    const showMatching = hasMore && (pageAll || matching);
    $('matching-bar').hidden = !showMatching;
    if (hasMore) {
      $('matching-text').textContent = matching
        ? '已全选当前筛选的全部 ' + totalFiltered + ' 个文件，批量操作会作用于全部筛选结果。'
        : '已选中本页 ' + files.length + ' 个；当前筛选共 ' + totalFiltered + ' 个文件。';
      $('matching-select').textContent = matching ? '只选本页' : '选择全部 ' + totalFiltered + ' 个';
    }

    const pickedFiles = matching ? [] : files.filter(file => state.chosen.has(file.file_id));
    const activePicked = pickedFiles.filter(file => file.active).length;
    const queuedPicked = pickedFiles.filter(file => file.queued).length;
    const startable = matching
      ? picked > 0
      : pickedFiles.some(file => !file.active && !file.queued && ['pending', 'failed', 'exported'].includes(file.status));
    const blocked = activePicked > 0 || queuedPicked > 0;
    const canCopy = !matching && pickedFiles.some(validLink);

    $('act-download').disabled = !startable || blocked;
    $('act-links').disabled = !startable || blocked;
    $('act-copy').disabled = !canCopy;
    $('act-cancel-queue').hidden = matching || !queuedPicked;
    $('act-cancel-queue').textContent = '取消排队 (' + queuedPicked + ')';
    $('act-cancel-queue').disabled = !queuedPicked || activePicked > 0;
    $('act-skip').disabled = !picked || blocked;
    $('act-mark-done').disabled = !picked || blocked;
    $('act-handback').disabled = !picked || blocked;
    $('act-purge').disabled = !picked;
    $('selection-note').textContent = matching
      ? '将作用于当前筛选的 ' + picked + ' 个文件'
      : activePicked
        ? '正在处理的文件不能批量操作，请稍后或先暂停全部'
        : queuedPicked
          ? '选中的文件在排队：可先取消排队，正在处理的不能单独取消'
          : '';
  }

  function batchMessage(op, data) {
    if (op === 'enqueue') {
      const parts = [];
      if (data.added !== undefined) parts.push('新增 ' + data.added);
      if (data.already !== undefined) parts.push('已在队列 ' + data.already);
      if (data.replaced !== undefined) parts.push('替换 ' + data.replaced);
      if (data.busy !== undefined) parts.push('正在处理 ' + data.busy);
      if (data.not_applicable !== undefined) parts.push('不适用 ' + data.not_applicable);
      return parts.length ? parts.join(' · ') : '已提交';
    }
    if (op === 'cancel-queue') return data.message || '已取消 ' + (data.cancelled || 0) + ' 个排队中的文件';
    if (op === 'skip') return '已跳过 ' + (data.updated || 0) + ' 个文件';
    if (op === 'mark-done') return '已标为完成 ' + (data.updated || 0) + ' 个文件';
    if (op === 'handback') return '已改回待下载 ' + (data.updated || 0) + ' 个文件';
    if (op === 'files/delete') return data.message || '已清除 ' + (data.deleted || 0) + ' 条文件记录；磁盘上已下载的文件未删除';
    return data.message || '已提交';
  }

  async function runBatch(op, extra) {
    if (!state.albumId) return;
    const id = state.albumId;
    const body = Object.assign(scopeBody(), extra || {});
    const data = await api(albumPath(id, op), body);
    if (id !== state.albumId) return;
    clearSelection();
    if (op === 'enqueue' && state.snapshot && state.snapshot.paused) {
      // 入队成功但队列暂停时，必须说清下一步，否则看起来像“点下载没反应”。
      notify(batchMessage(op, data) + ' · 队列已暂停，点顶栏「继续」开始下载', 'warn');
    } else {
      notify(batchMessage(op, data));
    }
    markDirty();
    await refresh();
  }

  async function retryOne(fileId) {
    if (!state.albumId) return;
    const id = state.albumId;
    await api(albumPath(id, 'enqueue'), { file_ids: [fileId], action: 'download' });
    if (id !== state.albumId) return;
    if (state.snapshot && state.snapshot.paused) {
      notify('已加入队列 · 队列已暂停，点顶栏「继续」开始下载', 'warn');
    } else {
      notify('已提交重试');
    }
    markDirty();
    await refresh();
  }

  async function copyLinks(files) {
    const links = files.filter(validLink).map(file => file.download_url);
    if (!links.length) {
      notify('选中的文件没有有效下载链接', 'warn');
      return;
    }
    await copyText(links.join('\n'), '已复制下载链接');
  }

  async function purgeSelected() {
    if (!state.albumId) return;
    const matching = state.selectAllMatching;
    const count = matching ? (state.album ? state.album.total_filtered : 0) : state.chosen.size;
    if (!count) return;
    const done = matching ? 0 : ((state.album && state.album.files) || [])
      .filter(file => state.chosen.has(file.file_id) && file.status === 'done').length;
    const question = '清除选中的 ' + count + ' 条文件记录？'
      + (done ? '\n其中已完成 ' + done + ' 个。' : '')
      + '\n只清除记录，不会删除磁盘上已下载的文件。';
    if (!window.confirm(question)) return;
    await runBatch('files/delete');
  }

  // ---------------- 筛选、搜索、分页 ----------------
  async function setFilter(filter) {
    if (!FILTERS.some(item => item.key === filter)) return;
    if (filter === state.filter) {
      // 再次点“失败”芯片时清掉原因筛选，回到全部失败文件。
      if (!state.reasonFilter) return;
      state.reasonFilter = '';
      state.page = 1;
      state.chipKey = '';
      clearSelection();
      await loadAlbum('filter');
      return;
    }
    state.filter = filter;
    state.reasonFilter = '';
    state.page = 1;
    state.chipKey = '';
    clearSelection();
    renderFilterChips();
    await loadAlbum('filter');
  }

  async function setSort(key) {
    if (!SORT_KEYS.includes(key)) return;
    if (state.sort === key) state.dir = -state.dir;
    else {
      state.sort = key;
      state.dir = 1;
    }
    state.page = 1;
    clearSelection();
    await loadAlbum('sort');
  }

  async function setPage(page) {
    if (!state.album) return;
    const pages = Math.max(1, state.album.pages || 1);
    const next = Math.min(pages, Math.max(1, Math.floor(page)));
    if (next === state.page) return;
    state.page = next;
    clearSelection();
    await loadAlbum('page');
  }

  async function setPageSize(size) {
    const value = Number(size);
    if (!PAGE_SIZES.includes(value) || value === state.pageSize) return;
    state.pageSize = value;
    state.page = 1;
    clearSelection();
    await loadAlbum('page-size');
  }

  // 搜索框 200ms 防抖：连续输入只发一次详情请求，并回到第 1 页。
  function applySearch(value) {
    clearTimeout(searchTimer);
    searchTimer = setTimeout(() => {
      const q = String(value || '').trim();
      if (q === state.q) return;
      state.q = q;
      state.page = 1;
      clearSelection();
      guard(() => loadAlbum('search'));
    }, SEARCH_DELAY);
  }

  // ---------------- 外部检查与单相册动作 ----------------
  async function runCheck() {
    if (!state.albumId) return;
    const id = state.albumId;
    const folder = ($('folder-input').value || '').trim();
    if (!folder) {
      notify('请选择或输入外部下载文件夹', 'error');
      $('folder-input').focus();
      return;
    }
    const data = await api(albumPath(id, 'check'), { folder: folder });
    if (id !== state.albumId) return;
    const text = '已完成 ' + (data.completed || []).length
      + ' · 缺失 ' + (data.missing || []).length
      + ' · 不完整 ' + (data.mismatched || []).length
      + ' · 内容待确认 ' + (data.unverified || []).length;
    $('check-result').textContent = text;
    state.folderTouched = false;
    notify('检查完成：' + text + '；已切到“失败”筛选，可直接勾选补下');
    state.filter = 'failed';
    state.reasonFilter = '';
    state.page = 1;
    state.chipKey = '';
    clearSelection();
    markDirty();
    await refresh();
  }

  async function pickCheckFolder() {
    const current = ($('folder-input').value || '').trim();
    const data = await api('pick-folder', { initial: current || null });
    if (data.path) {
      $('folder-input').value = data.path;
      state.folderTouched = true;
      notify('已选择外部下载文件夹');
    } else {
      notify('没有选择文件夹，也可以手动输入路径', 'warn');
    }
  }

  // ---------------- 添加相册 ----------------
  async function submitAdd(value) {
    const url = String(value || '').trim();
    if (!url) {
      notify('请先粘贴相册链接或单文件链接', 'error');
      $('url').focus();
      return;
    }
    if (state.adding) return;
    state.adding = true;
    const submit = $('add-submit');
    submit.disabled = true;
    submit.textContent = '正在解析…';
    try {
      const data = await api('albums', { url: url });
      const input = $('url');
      if (input.value.trim() === url) input.value = '';
      await openAlbum(data.album_id);
      await refresh();
      notify('已添加相册「' + (data.title || data.album_id) + '」');
    } finally {
      state.adding = false;
      submit.disabled = false;
      submit.textContent = '添加';
    }
  }

  async function submitBatchImport(text) {
    const urls = String(text || '').split(/\r?\n/).map(line => line.trim()).filter(Boolean);
    if (!urls.length) {
      notify('请粘贴至少一条链接，每行一条', 'error');
      $('batch-urls').focus();
      return;
    }
    const submit = $('batch-submit');
    submit.disabled = true;
    submit.textContent = '正在导入…';
    try {
      const data = await api('albums/batch', { urls: urls });
      const added = data.added || [];
      const errors = data.errors || [];
      const lines = ['已导入 ' + added.length + ' 个相册' + (errors.length ? '，失败 ' + errors.length + ' 条' : '')];
      if (data.stopped_reason) lines.push(data.stopped_reason);
      for (const item of errors.slice(0, 5)) {
        lines.push('· ' + (item.url || '链接') + '：' + (item.error || '导入失败'));
      }
      if (errors.length > 5) lines.push('… 另有 ' + (errors.length - 5) + ' 条失败');
      $('batch-summary').textContent = lines.join('\n');
      notify('批量导入完成：成功 ' + added.length + ' 个，失败 ' + errors.length + ' 个', errors.length ? 'warn' : '');
      if (added.length) {
        $('batch-urls').value = '';
        await openAlbum(added[0].album_id);
      }
      await refresh();
    } finally {
      submit.disabled = false;
      submit.textContent = '开始导入';
    }
  }

  function toggleBatchMode(show) {
    const box = $('batch-box');
    const form = $('add-form');
    const next = show === undefined ? box.hidden : !!show;
    box.hidden = !next;
    form.hidden = next;
    // 关闭或重新打开批量导入时清掉上一次的导入摘要。
    const summary = $('batch-summary');
    if (summary) summary.textContent = '';
    $('batch-toggle').textContent = next ? '改用单条添加' : '批量粘贴多条链接';
    $('batch-toggle').setAttribute('aria-expanded', next ? 'true' : 'false');
    if (next) $('batch-urls').focus();
    else $('url').focus();
  }

  // ---------------- 设置抽屉 ----------------
  const SETTINGS_FIELDS = {
    download_root: 'set-download-root',
    image_concurrency: 'set-image-concurrency',
    video_concurrency: 'set-video-concurrency',
    web_request_interval: 'set-request-interval',
    web_cooldown: 'set-cooldown',
    fail_pause_after: 'set-fail-pause-after',
    domains: 'set-domains',
    api_url: 'set-api-url',
    sign_url: 'set-sign-url',
    api_timeout: 'set-api-timeout',
    read_timeout: 'set-read-timeout',
    config_path: 'set-config-path',
    state_db: 'set-state-db'
  };
  const DEFAULT_FAIL_PAUSE_AFTER = 3;

  function fillSettings(data) {
    const defaults = data.defaults || {};
    for (const key of Object.keys(SETTINGS_FIELDS)) {
      const node = $(SETTINGS_FIELDS[key]);
      if (!node) continue;
      let value = data[key];
      // 旧版后端未返回该字段时，优先用后端默认值，最后才回落到本地默认 3。
      if (key === 'fail_pause_after' && (value === undefined || value === null || value === '')) {
        value = defaults.fail_pause_after;
        if (value === undefined || value === null || value === '') value = DEFAULT_FAIL_PAUSE_AFTER;
      }
      node.value = Array.isArray(value) ? value.join('\n') : value === undefined || value === null ? '' : String(value);
    }
  }

  function collectSettings() {
    const failPauseRaw = ($('set-fail-pause-after').value || '').trim();
    const settings = {
      download_root: ($('set-download-root').value || '').trim(),
      image_concurrency: Number($('set-image-concurrency').value),
      video_concurrency: Number($('set-video-concurrency').value),
      web_request_interval: Number($('set-request-interval').value),
      web_cooldown: Number($('set-cooldown').value),
      domains: ($('set-domains').value || '').split(/\r?\n/).map(line => line.trim()).filter(Boolean),
      api_url: ($('set-api-url').value || '').trim(),
      sign_url: ($('set-sign-url').value || '').trim(),
      api_timeout: Number($('set-api-timeout').value),
      read_timeout: Number($('set-read-timeout').value)
    };
    // 留空表示沿用当前设置；填写了就必须是 1–20 的整数。
    if (failPauseRaw) {
      const failPause = Number(failPauseRaw);
      if (!Number.isInteger(failPause) || failPause < 1 || failPause > 20) {
        throw new Error('连续失败暂停阈值须为 1–20 的整数');
      }
      settings.fail_pause_after = failPause;
    }
    if (!settings.download_root) throw new Error('请填写下载目录');
    if (!Number.isInteger(settings.image_concurrency) || settings.image_concurrency < 1 || settings.image_concurrency > 6) {
      throw new Error('图片同时下载数须为 1–6 的整数');
    }
    if (!Number.isInteger(settings.video_concurrency) || settings.video_concurrency < 1 || settings.video_concurrency > 3) {
      throw new Error('视频同时下载数须为 1–3 的整数');
    }
    const numbers = [
      ['web_request_interval', '请求间隔'],
      ['web_cooldown', '冷却时长'],
      ['api_timeout', '接口超时'],
      ['read_timeout', '读取超时']
    ];
    for (const [key, label] of numbers) {
      // 与后端 config._POSITIVE_NUMBERS 口径一致：必须严格大于 0。
      if (!Number.isFinite(settings[key]) || settings[key] <= 0) throw new Error(label + '须为正数');
    }
    if (!settings.domains.length) throw new Error('请至少填写一个镜像域名');
    return settings;
  }

  function setSettingsStatus(text, kind) {
    const node = $('settings-status');
    if (!node) return;
    node.textContent = text || '';
    node.className = 'muted small settings-status' + (kind === 'error' ? ' error' : '');
  }

  async function openSettings() {
    const drawer = $('settings-drawer');
    drawer.hidden = false;
    drawer.setAttribute('aria-hidden', 'false');
    setSettingsStatus('正在读取设置…');
    try {
      const data = await api('settings');
      fillSettings(data);
      setSettingsStatus('');
      $('set-download-root').focus();
    } catch (error) {
      // 抽屉遮住页面，错误必须写在抽屉里，而不是被盖住的顶部提示条。
      setSettingsStatus('读取设置失败：' + errorText(error), 'error');
    }
  }

  function closeSettings() {
    const drawer = $('settings-drawer');
    drawer.hidden = true;
    drawer.setAttribute('aria-hidden', 'true');
  }

  async function saveSettings() {
    let settings;
    try {
      settings = collectSettings();
    } catch (error) {
      setSettingsStatus(error.message || String(error), 'error');
      return;
    }
    let data;
    try {
      data = await api('settings', { settings: settings });
    } catch (error) {
      setSettingsStatus('保存设置失败：' + errorText(error), 'error');
      return;
    }
    setSettingsStatus((data && data.message) || '设置已保存');
    notify((data && data.message) || '设置已保存');
    closeSettings();
    markDirty();
    await refresh();
  }

  async function pickDownloadFolder() {
    const initial = ($('set-download-root').value || '').trim();
    let data;
    try {
      data = await api('pick-folder', { initial: initial || null });
    } catch (error) {
      setSettingsStatus('选择文件夹失败：' + errorText(error), 'error');
      return;
    }
    if (data.path) {
      $('set-download-root').value = data.path;
      setSettingsStatus('已选择下载目录，保存后生效');
    } else {
      setSettingsStatus('没有选择文件夹');
    }
  }

  // ---------------- 全局队列抽屉 ----------------
  function queueRows(data) {
    const list = Array.isArray(data) ? data
      : (data && (data.items || data.queue || data.queued || data.files)) || [];
    return list.filter(item => item && (item.file_id || item.name));
  }

  function renderQueueItems(rows) {
    const box = $('queue-list');
    if (!box) return;
    if (!rows.length) {
      box.replaceChildren(el('p', '当前没有排队中的文件', 'side-empty'));
      return;
    }
    const nodes = rows.map(item => {
      const row = el('div', undefined, 'queue-row');
      const name = el('strong', item.name || item.file_id, 'queue-name');
      name.title = item.name || '';
      const lane = item.lane === 'video' ? '视频' : item.lane === 'image' ? '图片' : '';
      const meta = el('span', [item.album_title || item.album_id || '', lane].filter(Boolean).join(' · '), 'muted small');
      const cancel = buttonEl('取消排队', () => guard(() => cancelQueueItem(item)), 'link-btn');
      cancel.disabled = !item.album_id || !item.file_id;
      row.append(name, meta, cancel);
      return row;
    });
    box.replaceChildren(...nodes);
  }

  async function loadQueue() {
    const status = $('queue-status');
    if (status) {
      status.textContent = '正在读取队列…';
      status.className = 'muted small';
    }
    try {
      const data = await api('queue');
      const rows = queueRows(data);
      renderQueueItems(rows);
      if (status) {
        const total = Number(data && data.total);
        const count = Number.isFinite(total) ? Math.max(rows.length, total) : rows.length;
        status.textContent = '共 ' + count + ' 个文件排队中'
          + (rows.length < count ? '（仅显示前 200 条）' : '');
      }
    } catch (error) {
      if (status) {
        status.textContent = '读取队列失败：' + errorText(error);
        status.className = 'muted small error';
      }
    }
  }

  async function openQueueDrawer() {
    const drawer = $('queue-drawer');
    if (!drawer) return;
    drawer.hidden = false;
    drawer.setAttribute('aria-hidden', 'false');
    await loadQueue();
    $('queue-close').focus();
  }

  function closeQueueDrawer() {
    const drawer = $('queue-drawer');
    if (!drawer) return;
    drawer.hidden = true;
    drawer.setAttribute('aria-hidden', 'true');
  }

  async function cancelQueueItem(item) {
    if (!item || !item.album_id || !item.file_id) return;
    const data = await api(albumPath(item.album_id, 'cancel-queue'), { file_ids: [item.file_id] });
    notify((data && data.message) || '已取消排队');
    markDirty();
    await loadQueue();
    await refresh();
  }

  // ---------------- 停止服务 ----------------
  async function startShutdown() {
    if (state.stopping) return;
    if (!window.confirm('停止本地服务？\n正在下载的文件会按暂停规则收尾，之后需要重新运行程序才能继续。')) return;
    state.stopping = true;
    stopPolling();
    try {
      const data = await api('server/shutdown', {});
      notify(data.message || '正在停止本地服务…');
    } catch (error) {
      // 服务可能在返回前就关闭了连接，这仍然算停止成功。
    }
    showStopped();
  }

  function showStopped() {
    state.stopping = true;
    stopPolling();
    document.body.className = 'service-stopped';
    $('stopped-bar').hidden = false;
    for (const id of ['pause', 'settings-open', 'shutdown', 'add-submit', 'batch-submit',
                      'quick-image-concurrency', 'quick-video-concurrency', 'queued-open',
                      'host-health-retry', 'banner-dismiss', 'show-failed', 'settings-save',
                      'queue-refresh']) {
      const node = $(id);
      if (node) node.disabled = true;
    }
    closeQueueDrawer();
    notify('本地服务已停止，可关闭此标签页');
  }

  // ---------------- 视图切换与启动 ----------------
  function setPane(kind, detail) {
    const guide = $('guide');
    const box = $('detail');
    guide.hidden = kind === 'detail';
    box.hidden = kind !== 'detail';
    if (kind === 'detail') return;
    const title = $('guide-title');
    const hint = $('guide-hint');
    if (kind === 'loading') {
      title.textContent = '正在读取相册…';
      hint.textContent = '正在向本机服务获取这一页的文件列表';
    } else if (kind === 'error') {
      title.textContent = '相册读取失败';
      hint.textContent = detail || '暂时无法读取这个相册，请稍后重试';
    } else {
      title.textContent = '还没有选择相册';
      hint.textContent = '在左侧粘贴相册链接或单文件链接，点“添加”开始；已有相册点标题即可打开。打开相册后可用“检查外部下载文件夹”，把已经下过或下了一半的文件登记进来。';
    }
    $('guide-retry').hidden = kind !== 'error';
    $('guide-paste').hidden = kind === 'error';
  }

  async function showFailed() {
    const albums = state.albums || [];
    const failedAlbum = id => albums.some(album => album.id === id && album.failed > 0);
    const last = ((state.snapshot && state.snapshot.recent_failures) || []).slice(-1)[0];
    let targetId = last && failedAlbum(last.album_id) ? last.album_id : '';
    if (!targetId && state.albumId && failedAlbum(state.albumId)) targetId = state.albumId;
    if (!targetId) {
      const first = albums.find(album => album.failed > 0);
      targetId = first ? first.id : '';
    }
    if (!targetId) {
      notify('当前没有失败的文件', 'warn');
      return;
    }
    await openAlbum(targetId);
    await setFilter('failed');
  }

  async function togglePause() {
    const paused = !!(state.snapshot && state.snapshot.paused);
    const button = $('pause');
    if (!paused) {
      button.disabled = true;
      button.textContent = '正在暂停…';
    }
    try {
      await api(paused ? 'queue/resume' : 'queue/pause', {});
      if (paused) {
        // 重新运行后，之前的暂停提醒不再适用。
        if (state.noticeSource === 'pause') clearNotice();
        else notify('已继续下载');
      } else {
        notify('已暂停全部；正在处理的文件会按暂停规则收尾', 'warn', { source: 'pause' });
      }
      markDirty();
      await refresh();
    } finally {
      renderTop();
    }
  }

  // ---------------- 下拉菜单 ----------------
  // 只记录展开中的菜单，不依赖 querySelectorAll，便于离线单测。
  const openMenus = new Set();

  function rememberMenu(menu) {
    if (!menu || menu.tagName !== 'DETAILS') return;
    if (menu.open) openMenus.add(menu);
    else openMenus.delete(menu);
  }

  function closeMenus(except) {
    for (const menu of [...openMenus]) {
      if (menu === except) continue;
      menu.open = false;
      openMenus.delete(menu);
    }
  }

  // 沿 parentNode 向上找所属的 details.menu（假 DOM 里没有 closest）。
  function menuOf(node) {
    let current = node || null;
    while (current) {
      if (current.tagName === 'DETAILS'
          && String(current.className || '').split(/\s+/).includes('menu')) {
        return current;
      }
      current = current.parentNode || null;
    }
    return null;
  }

  function isMenuItem(node) {
    return !!node && node.tagName === 'BUTTON'
      && String(node.className || '').split(/\s+/).includes('menu-item');
  }

  function bindEvents() {
    const form = $('add-form');
    if (form) form.addEventListener('submit', event => {
      event.preventDefault();
      guard(() => submitAdd($('url').value));
    });
    $('batch-toggle').addEventListener('click', () => toggleBatchMode());
    $('batch-submit').addEventListener('click', () => guard(() => submitBatchImport($('batch-urls').value)));
    $('batch-cancel').addEventListener('click', () => toggleBatchMode(false));
    $('pause').addEventListener('click', () => guard(togglePause));
    $('settings-open').addEventListener('click', () => guard(openSettings));
    $('settings-close').addEventListener('click', closeSettings);
    $('settings-cancel').addEventListener('click', closeSettings);
    $('settings-save').addEventListener('click', () => guard(saveSettings));
    $('settings-pick-folder').addEventListener('click', () => guard(pickDownloadFolder));
    $('shutdown').addEventListener('click', () => guard(startShutdown));
    $('show-failed').addEventListener('click', () => guard(showFailed));
    $('banner-dismiss').addEventListener('click', () => guard(dismissBanner));
    $('notice-close').addEventListener('click', clearNotice);
    $('host-health-retry').addEventListener('click', () => guard(clearHostHealth));
    $('queued-open').addEventListener('click', () => guard(openQueueDrawer));
    $('queue-close').addEventListener('click', closeQueueDrawer);
    $('queue-refresh').addEventListener('click', () => guard(loadQueue));
    $('guide-paste').addEventListener('click', () => {
      toggleBatchMode(false);
      $('url').focus();
    });
    $('guide-retry').addEventListener('click', () => guard(() => (state.albumId ? loadAlbum('retry') : refresh())));
    $('album-refresh').addEventListener('click', () => guard(() => refreshAlbum(state.albumId, state.album && state.album.title)));
    $('album-menu-refresh').addEventListener('click', () => guard(() => refreshAlbum(state.albumId, state.album && state.album.title)));
    $('album-menu-remove').addEventListener('click', () => guard(() => removeAlbum(state.albumId)));
    $('album-menu-purge').addEventListener('click', () => guard(() => purgeAlbum(
      state.albumId, (state.album && state.album.title) || '', state.album ? state.album.total : undefined)));
    $('retry-failed').addEventListener('click', () => guard(async () => {
      if (!state.albumId) return;
      const id = state.albumId;
      await api(albumPath(id, 'retry-failed'), {});
      if (id !== state.albumId) return;
      if (state.snapshot && state.snapshot.paused) {
        notify('已提交重试 · 队列已暂停，点顶栏「继续」开始下载', 'warn');
      } else {
        notify('已提交重试失败的文件');
      }
      markDirty();
      await refresh();
    }));
    $('open-folder').addEventListener('click', () => guard(() => api(albumPath(state.albumId, 'open-folder'), {})));
    $('check-toggle').addEventListener('click', () => {
      const box = $('check-box');
      box.hidden = !box.hidden;
      if (!box.hidden) $('folder-input').focus();
    });
    $('folder-pick').addEventListener('click', () => guard(pickCheckFolder));
    $('folder-input').addEventListener('input', () => {
      state.folderTouched = true;
    });
    $('check-start').addEventListener('click', () => guard(runCheck));
    $('search').addEventListener('input', () => applySearch($('search').value));
    $('page-size').addEventListener('change', () => guard(() => setPageSize($('page-size').value)));
    $('page-first').addEventListener('click', () => guard(() => setPage(1)));
    $('page-prev').addEventListener('click', () => guard(() => setPage(state.page - 1)));
    $('page-next').addEventListener('click', () => guard(() => setPage(state.page + 1)));
    $('page-last').addEventListener('click', () => guard(() => setPage(state.album ? state.album.pages : 1)));
    $('page-go').addEventListener('click', () => guard(jumpToPage));
    $('page-jump').addEventListener('keydown', event => {
      if (event.key !== 'Enter') return;
      event.preventDefault();
      guard(jumpToPage);
    });
    $('quick-image-concurrency').addEventListener('change', () => guard(
      () => changeConcurrency('image', $('quick-image-concurrency').value)));
    $('quick-video-concurrency').addEventListener('change', () => guard(
      () => changeConcurrency('video', $('quick-video-concurrency').value)));
    for (const key of SORT_KEYS) {
      const node = $('sort-' + key);
      if (node) node.addEventListener('click', () => guard(() => setSort(key)));
    }
    $('select-page').addEventListener('change', () => selectPageAll($('select-page').checked));
    $('matching-select').addEventListener('click', selectAllMatchingNow);
    $('selection-clear').addEventListener('click', clearSelection);
    $('act-download').addEventListener('click', () => guard(() => runBatch('enqueue', { action: 'download' })));
    $('act-links').addEventListener('click', () => guard(() => runBatch('enqueue', { action: 'link' })));
    $('act-skip').addEventListener('click', () => guard(() => runBatch('skip')));
    $('act-mark-done').addEventListener('click', () => guard(() => runBatch('mark-done')));
    $('act-handback').addEventListener('click', () => guard(() => runBatch('handback')));
    $('act-cancel-queue').addEventListener('click', () => guard(() => runBatch('cancel-queue')));
    $('act-purge').addEventListener('click', () => guard(purgeSelected));
    $('act-copy').addEventListener('click', () => guard(() => copyLinks(
      ((state.album && state.album.files) || []).filter(file => state.chosen.has(file.file_id)))));
    document.addEventListener('keydown', event => {
      if (event.key !== 'Escape') return;
      closeMenus();
      if (!$('settings-drawer').hidden) closeSettings();
      if (!$('queue-drawer').hidden) closeQueueDrawer();
    });
    // 点菜单项后收起所属菜单；点空白处收起所有菜单。
    document.addEventListener('click', event => {
      const menu = menuOf(event.target);
      if (!menu) {
        closeMenus();
        return;
      }
      if (isMenuItem(event.target)) {
        menu.open = false;
        openMenus.delete(menu);
        return;
      }
      // 点另一个菜单的标题时，先收起别的菜单，交给浏览器切换本菜单。
      if (event.target && event.target.tagName === 'SUMMARY') closeMenus(menu);
    });
    // toggle 不冒泡，用捕获阶段记录展开状态。
    document.addEventListener('toggle', event => rememberMenu(event.target), true);
  }

  function boot() {
    if (state.booted) return;
    state.booted = true;
    bindEvents();
    const match = String(location.hash || '').match(/^#a=([A-Za-z0-9_-]+)$/);
    if (match) guard(() => openAlbum(match[1]));
    else setPane('guide');
    startKeepalive();
    startPolling();
  }

  // 供浏览器与离线单测共用；页面正常加载时不依赖这些导出。
  window.BunkrUI = {
    state: state,
    boot: boot,
    bindEvents: bindEvents,
    startPolling: startPolling,
    stopPolling: stopPolling,
    refresh: refresh,
    pollDelay: pollDelay,
    notify: notify,
    clearNotice: clearNotice,
    statusText: statusText,
    renderActiveCards: renderActiveCards,
    renderHostHealth: renderHostHealth,
    hostHealthRows: hostHealthRows,
    openQueueDrawer: openQueueDrawer,
    closeQueueDrawer: closeQueueDrawer,
    loadQueue: loadQueue,
    renderQueueItems: renderQueueItems,
    cancelQueueItem: cancelQueueItem,
    dismissBanner: dismissBanner,
    setReasonFilter: setReasonFilter,
    showFailed: showFailed,
    togglePause: togglePause,
    openAlbum: openAlbum,
    loadAlbum: loadAlbum,
    refreshAlbum: refreshAlbum,
    runCheck: runCheck,
    setFilter: setFilter,
    setSort: setSort,
    setPage: setPage,
    setPageSize: setPageSize,
    jumpToPage: jumpToPage,
    changeConcurrency: changeConcurrency,
    renderQuickConcurrency: renderQuickConcurrency,
    renderErrorSummary: renderErrorSummary,
    countFor: countFor,
    closeMenus: closeMenus,
    rememberMenu: rememberMenu,
    applySearch: applySearch,
    selectPageAll: selectPageAll,
    toggleChosen: toggleChosen,
    selectAllMatchingNow: selectAllMatchingNow,
    clearSelection: clearSelection,
    scopeBody: scopeBody,
    runBatch: runBatch,
    submitAdd: submitAdd,
    submitBatchImport: submitBatchImport,
    toggleBatchMode: toggleBatchMode,
    openSettings: openSettings,
    closeSettings: closeSettings,
    saveSettings: saveSettings,
    setSettingsStatus: setSettingsStatus,
    fillSettings: fillSettings,
    collectSettings: collectSettings,
    pickDownloadFolder: pickDownloadFolder,
    startShutdown: startShutdown,
    showStopped: showStopped,
    renderSelection: renderSelection,
    detailQuery: detailQuery,
    batchMessage: batchMessage,
    formatBytes: formatBytes,
    remainMinutes: remainMinutes,
    renderCooldown: renderCooldown
  };

  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot);
  else boot();
})();
