"""离线校验静态 WebUI：资源自洽、用语、分页/防抖/事件驱动的前端行为。

前端代码在 Node.js 上跑，使用极简假 DOM 与假 fetch；不联网，也不启动真实服务。
"""

import re
import shutil
import subprocess
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
STATIC = ROOT / "bunkrdl" / "static"
INDEX = STATIC / "index.html"
CSS = STATIC / "app.css"
APP = STATIC / "app.js"


# 假 DOM：只实现 app.js 真正用到的接口；children 是可索引的普通数组。
DOM_HARNESS = r"""
const assert = require('node:assert/strict');
const nodes = new Map();
const docListeners = {};

function makeNode(tag) {
  const node = {
    tagName: String(tag || 'div').toUpperCase(),
    _text: '', _children: [], _attrs: {}, listeners: {},
    dataset: {}, style: {}, value: '', hidden: false, checked: false, indeterminate: false,
    disabled: false, className: '', title: '', tabIndex: 0, scrollTop: 0, open: false,
    append(...items) { this._children.push(...items); },
    replaceChildren(...items) { this._children = items; },
    setAttribute(name, value) { this._attrs[name] = String(value); },
    getAttribute(name) { return name in this._attrs ? this._attrs[name] : null; },
    removeAttribute(name) { delete this._attrs[name]; },
    addEventListener(type, fn) { (this.listeners[type] = this.listeners[type] || []).push(fn); },
    removeEventListener() {},
    focus() { document.activeElement = this; },
    select() {},
    scrollIntoView() {},
    click() {
      for (const fn of this.listeners.click || []) fn({ preventDefault() {}, target: this });
    }
  };
  Object.defineProperty(node, 'textContent', {
    get() { return this._text + this._children.map(child => child.textContent).join(''); },
    set(value) { this._text = value === null || value === undefined ? '' : String(value); this._children = []; }
  });
  Object.defineProperty(node, 'children', { get() { return this._children; } });
  return node;
}

global.document = {
  readyState: 'loading',
  activeElement: null,
  body: makeNode('body'),
  getElementById(id) {
    if (!nodes.has(id)) nodes.set(id, makeNode('div'));
    return nodes.get(id);
  },
  createElement(tag) { return makeNode(tag); },
  addEventListener(type, fn) { (docListeners[type] = docListeners[type] || []).push(fn); }
};
global.location = { hash: '', pathname: '/' };
global.history = { replaceState() {} };
global.navigator = { clipboard: { writeText: async () => {} } };
global.window = { confirm: () => true };
global.__requests = [];
global.__respond = () => ({});
global.fetch = async (path, options) => {
  const body = options && options.body ? JSON.parse(options.body) : null;
  global.__requests.push({ path, method: (options && options.method) || 'GET', body });
  const result = global.__respond(path, body);
  if (result instanceof Error) {
    return { ok: false, status: 400, json: async () => ({ error: result.message }) };
  }
  return { ok: true, status: 200, json: async () => JSON.parse(JSON.stringify(result === undefined ? {} : result)) };
};
"""

# 每个检共用的小工具与数据工厂。
UI_PRELUDE = r"""
const UI = window.BunkrUI;
const S = UI.state;
const requests = global.__requests;
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
const route = fn => { global.__respond = fn; };
const resetRequests = () => { requests.length = 0; };
const isState = path => path.startsWith('/api/state');
const isDetail = path => path.startsWith('/api/albums/abc?');
const detailCalls = () => requests.filter(item => isDetail(item.path));
const noticeText = () => document.getElementById('notice-text').textContent;

function baseSnapshot(over) {
  return Object.assign({
    paused: false, pause_kind: '', pause_reason: '', stopping: false,
    lanes: {
      image: { setting: 2, effective: 2, cooldown_until: 0 },
      video: { setting: 1, effective: 1, cooldown_until: 0 }
    },
    active: [], speed: 0, queued: 0, queued_by_album: {}, consecutive_failures: 0, recent_failures: []
  }, over || {});
}

function statePayload(over) {
  over = over || {};
  return Object.assign({
    snapshot: baseSnapshot(over.snapshot),
    events: over.events || [],
    next: over.next === undefined ? 1 : over.next,
    albums: over.albums || [{ id: 'abc', album_id: 'abc', title: '测试相册', total: 100,
      status: '未完成', percent: 0, failed: 0, queued: 0 }]
  }, over);
}

function fileItem(index, over) {
  return Object.assign({
    file_id: 'f' + index, name: '文件 ' + index + '.jpg', kind: 'image', size: 1024,
    status: 'pending', attempts: 0, last_error: null, local_path: null,
    download_url: null, link_expires: null, queued: false, active: false, progress: null
  }, over || {});
}

function albumPayload(over) {
  over = over || {};
  const total = over.total === undefined ? 100 : over.total;
  const totalFiltered = over.total_filtered === undefined ? total : over.total_filtered;
  const pageSize = over.page_size || 100;
  const page = over.page || 1;
  let files = over.files;
  if (!files) {
    const count = over.files_count === undefined ? Math.min(pageSize, totalFiltered) : over.files_count;
    files = [];
    for (let i = 0; i < count; i += 1) files.push(fileItem((page - 1) * pageSize + i));
  }
  return Object.assign({
    album_id: 'abc', title: '测试相册', url: 'https://example.invalid/a/abc',
    counts: over.counts || { pending: total, downloading: 0, done: 0, failed: 0, exported: 0, skipped: 0 },
    total, total_filtered: totalFiltered, page, page_size: pageSize,
    pages: Math.max(1, Math.ceil(totalFiltered / pageSize)), percent: 0, folder: '', files
  }, over);
}

// 解析请求里的分页参数，保证假后端和真实接口一样只返回当前页。
function detailResponder(over) {
  over = over || {};
  return path => {
    if (isState(path)) return statePayload({ next: Number((path.split('since=')[1] || 0)) + 1 });
    const query = new URLSearchParams(path.split('?')[1] || '');
    const page = Number(query.get('page') || 1);
    const pageSize = Number(query.get('page_size') || 100);
    const total = over.total_filtered === undefined ? (over.total === undefined ? 100 : over.total) : over.total_filtered;
    return albumPayload(Object.assign({}, over, {
      page, page_size: pageSize, files_count: Math.min(pageSize, total)
    }));
  };
}
"""


def run_checks(checks, timeout=30):
    """把 app.js 跑在假 DOM 上，再执行 checks 里的断言。"""
    node = shutil.which("node")
    script = (
        "(async()=>{\n"
        + DOM_HARNESS
        + APP.read_text(encoding="utf-8")
        + UI_PRELUDE
        + checks
        + "\n})().catch(error=>{console.error(error && error.stack || error);process.exitCode=1});"
    )
    completed = subprocess.run(
        [node], input=script, text=True, encoding="utf-8",
        capture_output=True, timeout=timeout
    )
    if completed.returncode != 0:
        raise AssertionError("Node 断言失败：\n" + completed.stdout + completed.stderr)


class StaticAssetTests(unittest.TestCase):
    """静态资源自洽性：无外链、无个人路径、保留中文用语与可访问性标记。"""

    def test_files_exist_and_are_wired(self):
        for path in (INDEX, CSS, APP):
            self.assertTrue(path.is_file(), f"缺少 {path.name}")
            self.assertGreater(path.stat().st_size, 500, f"{path.name} 内容过少")
        html = INDEX.read_text(encoding="utf-8")
        self.assertIn('href="/static/app.css"', html)
        self.assertIn('src="/static/app.js"', html)
        self.assertIn("<html lang=\"zh-CN\">", html)
        self.assertIn('role="status"', html)
        self.assertIn('role="alert"', html)

    def test_失败汇总与快捷并发与分页跳转控件齐备(self):
        html = INDEX.read_text(encoding="utf-8")
        for element_id in ("quick-image-concurrency", "quick-video-concurrency",
                           "error-summary", "error-summary-list", "set-fail-pause-after",
                           "page-first", "page-last", "page-jump", "page-go"):
            self.assertIn('id="' + element_id + '"', html, element_id)
        tag = re.search(r'<input id="set-fail-pause-after"[^>]*>', html).group(0)
        for attr in ('type="number"', 'min="1"', 'max="20"', 'step="1"'):
            self.assertIn(attr, tag, tag)
        for option in ('value="6"', 'value="3"'):
            self.assertIn(option, html)
        css = CSS.read_text(encoding="utf-8")
        self.assertIn('.btn-danger {', css)
        self.assertIn('.error-summary {', css)
        # 窄屏：左栏自然高度、相册列表自身滚动、芯片换行。
        self.assertIn('max-height: none;', css)
        self.assertIn('.album-list { max-height: 220px; overflow: auto; }', css)
        self.assertIn('.chips { flex-wrap: wrap; }', css)
        # 暂停按钮不得再使用不存在的类名。
        self.assertNotIn("'btn danger'", APP.read_text(encoding="utf-8"))

    def test_新增提示条死节点健康与队列抽屉齐备(self):
        html = INDEX.read_text(encoding="utf-8")
        for element_id in ("notice-text", "notice-close", "host-health", "host-health-text",
                           "host-health-retry", "banner-dismiss", "queued-open",
                           "queue-drawer", "queue-list", "queue-close", "queue-refresh"):
            self.assertIn('id="' + element_id + '"', html, element_id)
        self.assertIn('aria-controls="queue-drawer"', html)
        self.assertNotIn('style="', html, "CSP 下页面不得有内联样式")
        css = CSS.read_text(encoding="utf-8")
        for selector in (".notice-close {", ".host-health {", ".queue-row {",
                         ".service-stopped main {", ".error-chip-active {"):
            self.assertIn(selector, css, selector)
        app = APP.read_text(encoding="utf-8")
        for token in ("NOTICE_TTL = 5000", "refreshQueued", "dismiss-pause", "hosts/clear",
                      "reason=", "试探中（单文件测试恢复）", "bannerDismissedFailures",
                      "已暂停（排队中）", "限速冷却中"):
            self.assertIn(token, app, token)

    def test_no_external_references_or_personal_paths(self):
        for path in (INDEX, CSS, APP):
            text = path.read_text(encoding="utf-8")
            self.assertNotIn("http://", text, f"{path.name} 不应有外部 http 资源")
            self.assertNotIn("https://", text, f"{path.name} 不应有外部 https 资源")
            self.assertNotIn("//cdn.", text)
            self.assertNotIn("integrity=", text)
            self.assertNotRegex(text, r"[A-Za-z]:[\\/](Users|Documents and Settings)[\\/]", path.name)
            self.assertNotIn("/" + "home/", text, f"{path.name} 不应带个人目录")
            self.assertNotIn("file://", text)
        self.assertNotIn("url(", CSS.read_text(encoding="utf-8").replace("url(data:", ""))

    def test_wording_and_required_controls(self):
        html = INDEX.read_text(encoding="utf-8")
        for text in ("下载链接", "检查外部下载文件夹", "全选本页可勾选的文件",
                     "停止服务", "设置", "批量粘贴多条链接", "刷新相册",
                     "本地服务已停止，可关闭此标签页"):
            self.assertIn(text, html, text)
        app = APP.read_text(encoding="utf-8")
        for text in ("下载链接", "链接已生成", "检查外部下载文件夹",
                     "只清除记录，不会删除磁盘上已下载的文件", "没有有效下载链接"):
            self.assertIn(text, app, text)
        # 设置抽屉、批量导入、停止服务状态条、筛选芯片都是真实控件。
        for element_id in ("settings-drawer", "batch-box", "stopped-bar", "filter-chips",
                           "matching-bar", "page-size", "album-refresh"):
            self.assertIn('id="' + element_id + '"', html, element_id)

    def test_要求严格正数的输入框下限为正数(self):
        """后端 config.py 对这几个字段要求 0 < value，前端 min 不能是 0。"""
        html = INDEX.read_text(encoding="utf-8")
        fields = (("set-request-interval", "0.1"), ("set-cooldown", "1"),
                  ("set-api-timeout", "1"), ("set-read-timeout", "1"))
        for field_id, step in fields:
            match = re.search(r'<input id="' + field_id + r'"[^>]*>', html)
            self.assertIsNotNone(match, field_id)
            tag = match.group(0)
            self.assertIn('step="' + step + '"', tag, tag)
            min_match = re.search(r'min="([0-9.]+)"', tag)
            self.assertIsNotNone(min_match, field_id + " 缺少正数 min")
            self.assertGreater(float(min_match.group(1)), 0, tag)

    def test_frontend_has_no_inline_html_injection(self):
        app = APP.read_text(encoding="utf-8")
        self.assertNotIn("innerHTML", app)
        self.assertNotIn("document.write", app)
        self.assertNotIn("setInterval", app)
        # 轮询节奏与详情兜底周期是硬性要求。
        self.assertIn("POLL_BUSY = 1000", app)
        self.assertIn("POLL_IDLE = 3000", app)
        self.assertIn("DETAIL_TTL = 30000", app)
        self.assertIn("SEARCH_DELAY = 200", app)
        self.assertIn("page_size=", app)
        self.assertIn("select_matching", app)

    @unittest.skipUnless(shutil.which("node"), "需要 Node.js")
    def test_javascript_syntax(self):
        completed = subprocess.run(
            [shutil.which("node"), "--check", str(APP)],
            text=True, encoding="utf-8", capture_output=True, timeout=20
        )
        self.assertEqual(completed.returncode, 0, completed.stderr)


@unittest.skipUnless(shutil.which("node"), "需要 Node.js")
class FrontendBehaviourTests(unittest.TestCase):
    """分页、防抖、事件驱动刷新、跨页全选、设置抽屉、批量导入、停止服务。"""

    def test_snapshot_进度局部更新且不重拉相册(self):
        run_checks(r"""
route(path => {
  if (isState(path)) {
    return statePayload({
      next: 2,
      snapshot: { active: [{ work_id: 1, album_id: 'abc', file_id: 'f0', name: '文件 0.jpg',
        action: 'download', lane: 'image', bytes: 512, total: 1024, speed: 2048 }], speed: 2048 }
    });
  }
  return albumPayload({});
});
await UI.openAlbum('abc');
assert.equal(document.getElementById('files').children.length, 100, '每页只渲染 100 行');
resetRequests();
await UI.refresh();
assert.equal(detailCalls().length, 0, '收到 snapshot 后不得重新请求相册详情');
const row = document.getElementById('files').children[0];
assert.ok(row.textContent.includes('50%'), '进度条应由 snapshot.active 更新：' + row.textContent);
assert.ok(row.textContent.includes('2.0 KB/秒'), '速度应来自 snapshot.active');
assert.equal(document.getElementById('speed').textContent, '2.0 KB/秒');
assert.equal(document.getElementById('active-count').textContent, '1');
assert.equal(document.getElementById('active-panel').hidden, false, '有活跃任务时显示进行中卡片');
assert.equal(requests.length, 1, '只应发一次 state 请求：' + JSON.stringify(requests));
assert.ok(requests[0].path.startsWith('/api/state?since='), requests[0].path);
""")

    def test_事件驱动与三十秒兜底及轮询节奏(self):
        run_checks(r"""
route(path => isState(path) ? statePayload({ next: 2 }) : albumPayload({}));
await UI.openAlbum('abc');
resetRequests();

route(path => isState(path) ? statePayload({ next: 3 }) : albumPayload({}));
await UI.refresh();
assert.equal(detailCalls().length, 0, '空闲轮询不拉详情');
assert.equal(UI.pollDelay(), 3000, '空闲时 3 秒一轮');

route(path => isState(path) ? statePayload({ next: 4, events: [
  { type: 'done', album_id: 'other', file_id: 'x', sequence: 4 }
] }) : albumPayload({}));
await UI.refresh();
assert.equal(detailCalls().length, 0, '其他相册的事件不应拉当前相册详情');

route(path => isState(path) ? statePayload({ next: 5, events: [
  { type: 'done', album_id: 'abc', file_id: 'f0', sequence: 5 }
] }) : albumPayload({}));
await UI.refresh();
assert.equal(detailCalls().length, 1, '当前相册事件应触发一次详情重拉');

route(path => isState(path) ? statePayload({ next: 6 }) : albumPayload({}));
S.lastDetailAt = Date.now() - 31000;
await UI.refresh();
assert.equal(detailCalls().length, 2, '超过 30 秒应兜底重拉详情');

route(path => isState(path) ? statePayload({
  next: 7,
  snapshot: { active: [{ work_id: 1, album_id: 'abc', file_id: 'f0', action: 'download',
    bytes: 1, total: 2, speed: 1, lane: 'image', name: 'x' }] }
}) : albumPayload({}));
await UI.refresh();
assert.equal(detailCalls().length, 2, '活跃任务进度仍不应重拉详情');
assert.equal(UI.pollDelay(), 1000, '有活跃任务时 1 秒一轮');

route(path => isState(path) ? statePayload({ next: 8, snapshot: { queued: 3 } }) : albumPayload({}));
await UI.refresh();
assert.equal(UI.pollDelay(), 1000, '有排队任务时 1 秒一轮');
""")

    def test_服务端分页与搜索防抖(self):
        run_checks(r"""
route(detailResponder({ total: 5000 }));
await UI.openAlbum('abc');
assert.equal(document.getElementById('files').children.length, 100, '默认每页 100 行');
assert.ok(document.getElementById('page-info').textContent.includes('1 / 50'));
assert.equal(S.pageSize, 100);

resetRequests();
await UI.setPage(2);
assert.equal(requests.length, 1, '翻页只发一次详情请求');
assert.ok(requests[0].path.includes('page=2'), requests[0].path);
assert.equal(document.getElementById('files').children.length, 100);
assert.equal(S.page, 2);

resetRequests();
await UI.setPageSize(50);
assert.ok(requests[0].path.includes('page=1'), '换每页数量应回到第 1 页');
assert.ok(requests[0].path.includes('page_size=50'), requests[0].path);
assert.equal(document.getElementById('files').children.length, 50);
assert.equal(document.getElementById('page-info').textContent, '第 1 / 100 页');

// 200ms 防抖：连续输入只发一次详情请求，且 q 与 page=1 正确。
resetRequests();
UI.applySearch('报');
UI.applySearch('报告');
assert.equal(requests.length, 0, '防抖期内不应立即发请求');
await sleep(260);
const calls = detailCalls();
assert.equal(calls.length, 1, '连续输入只发一次详情请求：' + JSON.stringify(requests));
assert.ok(calls[0].path.includes('q=%E6%8A%A5%E5%91%8A'), calls[0].path);
assert.ok(calls[0].path.includes('page=1'), calls[0].path);
assert.equal(S.page, 1);
""")

    def test_跨页全选只提交_select_matching(self):
        run_checks(r"""
route((path, body) => {
  if (path === '/api/albums/abc/enqueue') {
    return { added: 5000, already: 0, replaced: 0, busy: 0, not_applicable: 0 };
  }
  return detailResponder({ total: 5000 })(path);
});
await UI.openAlbum('abc');
assert.equal(document.getElementById('filter-chips').children.length, 8, '筛选改为芯片栏');

UI.selectPageAll(true);
assert.equal(document.getElementById('matching-bar').hidden, false, '本页全选时提示跨页全选');
assert.ok(document.getElementById('matching-text').textContent.includes('5000'));
assert.equal(S.chosen.size, 100, '本页全选只保存本页 100 条');

UI.selectAllMatchingNow();
assert.equal(S.selectAllMatching, true);
assert.deepEqual(UI.scopeBody(), { select_matching: { filter: 'all', q: '' } });
assert.ok(document.getElementById('selected-count').textContent.includes('5000'));

resetRequests();
await UI.runBatch('enqueue', { action: 'download' });
const post = requests.find(item => item.method === 'POST' && item.path === '/api/albums/abc/enqueue');
assert.ok(post, '应提交批量入队：' + JSON.stringify(requests));
assert.deepEqual(post.body, { select_matching: { filter: 'all', q: '' }, action: 'download' });
assert.ok(!Object.prototype.hasOwnProperty.call(post.body, 'file_ids'), '全选筛选时不得发送几千个 file_ids');

UI.selectPageAll(true);
const scope = UI.scopeBody();
assert.equal(scope.file_ids.length, 100, '只选本页时发 file_ids');
assert.ok(!('select_matching' in scope));

await UI.setFilter('failed');
assert.equal(S.page, 1, '切换筛选回到第 1 页');
assert.equal(S.chosen.size, 0, '切换筛选清空选择');
assert.equal(S.selectAllMatching, false);

// 失败原因也属于“当前筛选”，跨页全选时必须一并提交。
S.selectAllMatching = true;
S.reasonFilter = '连接超时';
assert.deepEqual(UI.scopeBody(), {
  select_matching: { filter: 'failed', q: '', reason: '连接超时' }
});
""")

    def test_设置抽屉回填与保存(self):
        run_checks(r"""
let saved = null;
route((path, body) => {
  if (path === '/api/settings' && body) { saved = body; return { settings: body.settings, message: '设置已保存' }; }
  if (path === '/api/settings') {
    return {
      download_root: 'D:/下载', image_concurrency: 3, video_concurrency: 2, web_port: 8765,
      web_request_interval: 0.7, web_cooldown: 120, domains: ['bunkr.cr', 'bunkr.si'],
      api_url: 'https://dl.example/api', sign_url: 'https://sign.example/sign',
      api_timeout: 30, read_timeout: 30,
      config_path: 'C:/配置/config.toml', state_db: 'C:/状态/state.db'
    };
  }
  return statePayload({});
});

await UI.openSettings();
assert.equal(document.getElementById('settings-drawer').hidden, false);
assert.equal(document.getElementById('set-download-root').value, 'D:/下载');
assert.equal(document.getElementById('set-image-concurrency').value, '3');
assert.equal(document.getElementById('set-video-concurrency').value, '2');
assert.equal(document.getElementById('set-domains').value, 'bunkr.cr\nbunkr.si');
assert.equal(document.getElementById('set-config-path').value, 'C:/配置/config.toml');
assert.equal(document.getElementById('set-state-db').value, 'C:/状态/state.db');

document.getElementById('set-image-concurrency').value = '4';
document.getElementById('set-domains').value = 'bunkr.cr\nbunkr.ph';
await UI.saveSettings();
assert.ok(saved, '应提交设置');
assert.equal(saved.settings.image_concurrency, 4);
assert.deepEqual(saved.settings.domains, ['bunkr.cr', 'bunkr.ph']);
assert.equal(saved.settings.download_root, 'D:/下载');
assert.equal(document.getElementById('settings-drawer').hidden, true);

document.getElementById('set-image-concurrency').value = '9';
assert.throws(() => UI.collectSettings(), /1–6/);
""")

    def test_冷却进度条按本轮起点推进并在结束时清理(self):
        run_checks(r"""
const realNow = Date.now;
let clock = 1700000000000;
Date.now = () => clock;
const snap = until => ({ lanes: {
  image: { setting: 2, effective: 2, cooldown_until: until },
  video: { setting: 1, effective: 1, cooldown_until: 0 }
} });
const bar = document.getElementById('cooldown-bar');
try {
  UI.renderCooldown(snap(1700000100));
  assert.equal(bar.hidden, false, '冷却中应显示进度条');
  assert.equal(S.cooldownUntil.image, 1700000100);
  assert.equal(S.cooldownStart.image, 1700000000, '起点应为本轮首次观察到的时刻');
  assert.equal(bar.value, 0, '冷却刚开始时进度为 0%');

  // 一秒后轮询：冷却窗口未变，起点不得被重置。
  clock += 1000;
  UI.renderCooldown(snap(1700000100));
  assert.equal(S.cooldownStart.image, 1700000000, '轮询刷新不得重置起点');
  assert.equal(bar.value, 1, '进度条应随时间推进：' + bar.value);

  clock += 49000;
  UI.renderCooldown(snap(1700000100));
  assert.equal(bar.value, 50, '冷却过半时进度应为 50%：' + bar.value);

  // 新的冷却窗口才换起点。
  UI.renderCooldown(snap(1700000200));
  assert.equal(S.cooldownUntil.image, 1700000200);
  assert.equal(S.cooldownStart.image, 1700000050, '新窗口才记录新起点');
  assert.equal(bar.value, 0);

  clock = 1700000201000;
  UI.renderCooldown(snap(1700000200));
  assert.equal(bar.hidden, true, '冷却结束应隐藏进度条');
  assert.equal(S.cooldownUntil.image, 0, '冷却结束应清理 until');
  assert.equal(S.cooldownStart.image, 0, '冷却结束应清理起点');
} finally {
  Date.now = realNow;
}
""")

    def test_剩余分钟先除六十再向上取整(self):
        run_checks(r"""
const realNow = Date.now;
let clock = 1700000000000;
Date.now = () => clock;
const nowSec = () => clock / 1000;
try {
  assert.equal(UI.remainMinutes({ link_expires: nowSec() + 90 }), 2, '剩 90 秒应为 2 分钟');
  assert.equal(UI.remainMinutes({ link_expires: nowSec() + 60 }), 1, '整 60 秒为 1 分钟');
  assert.equal(UI.remainMinutes({ link_expires: nowSec() + 61 }), 2, '61 秒向上取整为 2 分钟');
  assert.equal(UI.remainMinutes({ link_expires: nowSec() + 1 }), 1);
  assert.equal(UI.remainMinutes({ link_expires: nowSec() - 10 }), 0, '已过期不返回负数');
  assert.equal(UI.remainMinutes({}), 0);
  for (const left of [0, 30, 90, 3599, 3601]) {
    const value = UI.remainMinutes({ link_expires: nowSec() + left });
    assert.ok(Number.isInteger(value), '分钟数不得是长小数：' + value);
  }
} finally {
  Date.now = realNow;
}
""")

    def test_设置数字字段按严格正数校验(self):
        run_checks(r"""
const setValue = (id, value) => { document.getElementById(id).value = value; };
setValue('set-download-root', 'D:/下载');
setValue('set-image-concurrency', '2');
setValue('set-video-concurrency', '1');
setValue('set-request-interval', '0.7');
setValue('set-cooldown', '120');
setValue('set-api-timeout', '30');
setValue('set-read-timeout', '30');
setValue('set-domains', 'bunkr.cr');
assert.equal(UI.collectSettings().web_cooldown, 120, '合法值应通过');
assert.equal(UI.collectSettings().web_request_interval, 0.7);

const fields = [
  ['set-request-interval', '请求间隔'], ['set-cooldown', '冷却时长'],
  ['set-api-timeout', '接口超时'], ['set-read-timeout', '读取超时']
];
for (const [id, label] of fields) {
  const keep = document.getElementById(id).value;
  document.getElementById(id).value = '0';
  assert.throws(() => UI.collectSettings(), /须为正数/, label + ' 为 0 时应报错');
  document.getElementById(id).value = '-1';
  assert.throws(() => UI.collectSettings(), /须为正数/, label + ' 为负数时应报错');
  document.getElementById(id).value = keep;
}
""")

    def test_批量导入与刷新相册(self):
        run_checks(r"""
let posted = null;
route((path, body) => {
  if (path === '/api/albums/batch' && body) {
    posted = body;
    return {
      added: [{ album_id: 'abc', title: '测试相册', total: 3, new_files: 3 }],
      errors: [{ url: 'https://bunkr.cr/a/bad', error: '链接无效' }],
      stopped_reason: ''
    };
  }
  if (path === '/api/albums/abc/refresh') {
    return { album_id: 'abc', title: '测试相册', total: 120, added: 20, existing: 100 };
  }
  return detailResponder({})(path);
});

await UI.submitBatchImport('https://bunkr.cr/a/abc\n\nhttps://bunkr.cr/a/bad\n');
assert.deepEqual(posted.urls, ['https://bunkr.cr/a/abc', 'https://bunkr.cr/a/bad'], '按行拆分并忽略空行');
const summary = document.getElementById('batch-summary').textContent;
assert.ok(summary.includes('已导入 1 个相册'), summary);
assert.ok(summary.includes('失败 1 条'), summary);
assert.ok(summary.includes('链接无效'), summary);
assert.ok(noticeText().includes('成功 1 个'));

await UI.refreshAlbum('abc', '测试相册');
assert.equal(noticeText(), '相册「测试相册」共 120 个文件，新增 20 个');
""")

    def test_停止服务二次确认并停止轮询(self):
        run_checks(r"""
let posted = null;
route(path => {
  if (path === '/api/server/shutdown') { posted = path; return { message: '本地服务已停止' }; }
  return detailResponder({})(path);
});
await UI.openAlbum('abc');
UI.startPolling();

window.confirm = () => false;
await UI.startShutdown();
assert.equal(posted, null, '取消确认时不应停止服务');
assert.equal(S.stopping, false);

window.confirm = () => true;
await UI.startShutdown();
assert.equal(posted, '/api/server/shutdown');
assert.equal(S.stopping, true);
assert.equal(document.getElementById('stopped-bar').hidden, false);
assert.equal(noticeText(), '本地服务已停止，可关闭此标签页');
assert.equal(S.pollTimer, 0, '停止服务后不得再排轮询');
assert.equal(document.getElementById('pause').disabled, true);
assert.ok(document.body.className.includes('service-stopped'), '停服后主区域应进入禁用状态');
resetRequests();
await UI.refresh();
assert.equal(requests.length, 0, '停服后不再发请求');
""")

    def test_筛选芯片数量与排序参数(self):
        run_checks(r"""
route(detailResponder({
  total: 10,
  counts: { pending: 4, downloading: 0, done: 3, failed: 2, exported: 1, skipped: 0 }
}));
await UI.openAlbum('abc');
const chips = document.getElementById('filter-chips').children;
const text = chips.map(chip => chip.textContent).join('|');
assert.ok(text.includes('全部10'), text);
assert.ok(text.includes('未完成7'), text);
assert.ok(text.includes('失败2'), text);
assert.ok(text.includes('链接已生成1'), text);
assert.ok(text.includes('已完成3'), text);

resetRequests();
await UI.setSort('name');
assert.ok(requests[0].path.includes('sort=name'), requests[0].path);
assert.ok(requests[0].path.includes('dir=1'), requests[0].path);
await UI.setSort('name');
assert.ok(requests[1].path.includes('dir=-1'), '再次点击同一列切换倒序');
assert.ok(document.getElementById('sort-name').textContent.includes('↓'));
await UI.setSort('size');
await UI.setSort('status');
assert.ok(requests[3].path.includes('sort=status'), requests[3].path);
""")

    def test_批量导入模式切换与空输入提示(self):
        run_checks(r"""
UI.toggleBatchMode(true);
assert.equal(document.getElementById('batch-box').hidden, false);
assert.equal(document.getElementById('add-form').hidden, true);
UI.toggleBatchMode(false);
assert.equal(document.getElementById('batch-box').hidden, true);
assert.equal(document.getElementById('add-form').hidden, false);

global.__respond = () => ({});
await UI.submitBatchImport('  \n  \n');
assert.ok(noticeText().includes('至少一条链接'));
""")

    def test_相册详情按页渲染且空页有占位行(self):
        run_checks(r"""
route(detailResponder({ total: 0 }));
await UI.openAlbum('abc');
assert.equal(document.getElementById('files').children.length, 1);
assert.equal(document.getElementById('files').children[0].textContent, '没有符合条件的文件');
assert.ok(document.getElementById('matching-bar').hidden);
""")

    def test_错误响应显示中文提示且不丢页面(self):
        run_checks(r"""
route(path => {
  if (isDetail(path)) return new Error('相册不存在');
  return statePayload({});
});
await UI.openAlbum('abc');
assert.ok(document.getElementById('guide').hidden === false);
assert.equal(document.getElementById('guide-title').textContent, '相册读取失败');
assert.ok(document.getElementById('guide-hint').textContent.includes('相册不存在'));
""")

    def test_图片视频芯片读取后端计数并在搜索时回落(self):
        run_checks(r"""
route(detailResponder({ total: 10, kind_counts: { image: 7, video: 3 } }));
await UI.openAlbum('abc');
const text = document.getElementById('filter-chips').children
  .map(chip => chip.textContent).join('|');
assert.ok(text.includes('图片7'), '无搜索词时直接显示后端统计：' + text);
assert.ok(text.includes('视频3'), text);
assert.ok(!text.includes('图片—'), text);

// 有搜索词时沿用服务端筛选计数，未取到前显示 —。
UI.applySearch('示例');
await sleep(260);
const searched = document.getElementById('filter-chips').children
  .map(chip => chip.textContent).join('|');
assert.ok(searched.includes('图片—'), '有搜索词时应回落服务端筛选计数：' + searched);
""")

    def test_失败原因汇总条显示并可点击切到失败筛选(self):
        run_checks(r"""
UI.bindEvents();
route(detailResponder({
  total: 10,
  error_summary: [
    { reason: '服务器繁忙（503）', count: 61 },
    { reason: '连接超时（可能是代理或网络问题）', count: 4 }
  ]
}));
await UI.openAlbum('abc');
const box = document.getElementById('error-summary');
assert.equal(box.hidden, false, '有失败原因时应显示汇总条');
const text = document.getElementById('error-summary-list').textContent;
assert.ok(text.includes('服务器繁忙（503）'), text);
assert.ok(text.includes('× 61'), text);
assert.equal(document.getElementById('error-summary-list').children.length, 2);

// 点一下直接切到“失败”筛选。
document.getElementById('error-summary-list').children[0].click();
await sleep(30);
assert.equal(S.filter, 'failed');
assert.equal(box.hidden, false, '“失败”筛选下仍显示汇总条');

// 与失败无关的筛选不显示。
await UI.setFilter('done');
assert.equal(box.hidden, true);
""")

    def test_失败原因汇总条在无数据时隐藏(self):
        run_checks(r"""
route(detailResponder({ total: 3 }));
await UI.openAlbum('abc');
assert.equal(document.getElementById('error-summary').hidden, true);
assert.equal(document.getElementById('error-summary-list').children.length, 0);
""")

    def test_顶栏并发快捷选择同步快照并提交(self):
        run_checks(r"""
UI.bindEvents();
let posted = null;
route((path, body) => {
  if (path === '/api/queue/concurrency' && body) { posted = body; return {}; }
  return statePayload({ next: 2, snapshot: { lanes: {
    image: { setting: 3, effective: 3, cooldown_until: 0 },
    video: { setting: 2, effective: 2, cooldown_until: 0 }
  } } });
});
await UI.refresh();
const imageSelect = document.getElementById('quick-image-concurrency');
const videoSelect = document.getElementById('quick-video-concurrency');
assert.equal(imageSelect.value, '3', '应与快照里的图片并发一致');
assert.equal(videoSelect.value, '2', '应与快照里的视频并发一致');

imageSelect.value = '1';
imageSelect.listeners.change[0]();
await sleep(20);
assert.deepEqual(posted, { lane: 'image', value: 1 }, '应调用并发接口：' + JSON.stringify(posted));
posted = null;

videoSelect.value = '3';
videoSelect.listeners.change[0]();
await sleep(20);
assert.deepEqual(posted, { lane: 'video', value: 3 });

// 超过上限的取值不提交。
resetRequests();
posted = null;
imageSelect.value = '9';
imageSelect.listeners.change[0]();
await sleep(20);
assert.equal(posted, null, '越界并发不提交');
""")

    def test_设置抽屉读写连续失败暂停阈值(self):
        run_checks(r"""
let saved = null;
const payload = {
  download_root: 'D:/下载', image_concurrency: 3, video_concurrency: 2,
  web_request_interval: 0.7, web_cooldown: 120, domains: ['bunkr.cr'],
  api_url: 'https://dl.example/api', sign_url: 'https://sign.example/sign',
  api_timeout: 30, read_timeout: 60, fail_pause_after: 5,
  config_path: 'C:/配置/config.toml', state_db: 'C:/状态/state.db'
};
route((path, body) => {
  if (path === '/api/settings' && body) { saved = body; return { settings: body.settings }; }
  if (path === '/api/settings') return payload;
  return statePayload({});
});
await UI.openSettings();
const field = document.getElementById('set-fail-pause-after');
assert.equal(field.value, '5', '应回填后端返回的阈值');

field.value = '7';
await UI.saveSettings();
assert.equal(saved.settings.fail_pause_after, 7);

for (const bad of ['0', '21', '2.5', 'abc']) {
  field.value = bad;
  assert.throws(() => UI.collectSettings(), /1–20/, bad + ' 应被拦截');
}
field.value = '';
assert.equal(UI.collectSettings().fail_pause_after, undefined, '留空表示沿用当前设置');

// 后端默认值优先于本地默认。
UI.fillSettings({ defaults: { fail_pause_after: 4 } });
assert.equal(field.value, '4', '应优先使用后端默认值');
// 旧版后端未返回该字段时回落到默认 3。
UI.fillSettings({});
assert.equal(field.value, '3');
""")

    def test_分页首页末页与页码跳转(self):
        run_checks(r"""
UI.bindEvents();
route(detailResponder({ total: 5000 }));
await UI.openAlbum('abc');
const first = document.getElementById('page-first');
const last = document.getElementById('page-last');
assert.equal(first.disabled, true, '第 1 页时“首页”不可用');
assert.equal(last.disabled, false);
assert.ok(document.getElementById('page-info').textContent.includes('1 / 50'));

last.click();
await sleep(40);
assert.equal(S.page, 50, '末页应跳到最后一页');
assert.ok(document.getElementById('page-info').textContent.includes('50 / 50'));
assert.equal(last.disabled, true);

first.click();
await sleep(40);
assert.equal(S.page, 1, '首页应回到第 1 页');
assert.equal(first.disabled, true);

resetRequests();
document.getElementById('page-jump').value = '7';
document.getElementById('page-go').click();
await sleep(40);
assert.equal(S.page, 7, '跳转按钮应跳到指定页');
assert.ok(requests.some(item => item.path.includes('page=7')), JSON.stringify(requests));

resetRequests();
document.getElementById('page-jump').value = '999';
await UI.jumpToPage();
assert.equal(requests.length, 0, '越界页码不发请求');
assert.equal(S.page, 7);
assert.ok(noticeText().includes('1 至 50'));
""")

    def test_点击空白或按_Escape_收起菜单(self):
        run_checks(r"""
UI.bindEvents();
const details = document.createElement('details');
details.className = 'menu';
const summary = document.createElement('summary');
summary.parentNode = details;
const item = document.createElement('button');
item.className = 'menu-item';
item.parentNode = details;
details.append(summary, item);

details.open = true;
UI.rememberMenu(details);
docListeners.click.forEach(fn => fn({ target: item }));
assert.equal(details.open, false, '点菜单项后应收起所属菜单');

details.open = true;
UI.rememberMenu(details);
docListeners.click.forEach(fn => fn({ target: document.body }));
assert.equal(details.open, false, '点空白处应收起菜单');

details.open = true;
UI.rememberMenu(details);
document.getElementById('settings-drawer').hidden = false;
docListeners.keydown.forEach(fn => fn({ key: 'Escape' }));
assert.equal(details.open, false, 'Escape 应收起菜单');
assert.equal(document.getElementById('settings-drawer').hidden, true, 'Escape 应同时关闭设置抽屉');
""")

    def test_暂停按钮按暂停类型使用不同样式(self):
        run_checks(r"""
const paused = kind => statePayload({ next: 2, snapshot: {
  paused: true, pause_kind: kind, pause_reason: '连续失败，已暂停', active: []
} });
route(path => isState(path) ? paused('failures') : albumPayload({}));
await UI.refresh();
assert.equal(document.getElementById('pause').className, 'btn btn-danger',
             '自动暂停应标红提醒');
assert.equal(document.getElementById('pause').textContent, '继续');

route(path => isState(path) ? paused('user') : albumPayload({}));
await UI.refresh();
assert.equal(document.getElementById('pause').className, 'btn btn-primary',
             '手动暂停应突出“继续”主动作');

route(path => isState(path) ? paused('restart') : albumPayload({}));
await UI.refresh();
assert.equal(document.getElementById('pause').className, 'btn btn-primary');

route(path => isState(path) ? statePayload({ next: 3 }) : albumPayload({}));
await UI.refresh();
assert.equal(document.getElementById('pause').className, 'btn', '正常运行时保持普通样式');
assert.equal(document.getElementById('pause').textContent, '暂停全部');
""")

    def test_提示条可关闭且轮询恢复与继续后自动清除(self):
        run_checks(r"""
UI.bindEvents();
route(path => isState(path) ? statePayload({ next: 2 }) : {});
UI.notify('无法连接到本机服务', 'error', { source: 'poll' });
assert.equal(noticeText(), '无法连接到本机服务');
assert.equal(document.getElementById('notice').hidden, false);
assert.ok(document.getElementById('notice').className.includes('notice-error'));

await UI.refresh();
assert.equal(noticeText(), '', '轮询恢复后应清掉断连红字');
assert.equal(document.getElementById('notice').hidden, true);

UI.notify('已暂停全部', 'warn', { source: 'pause' });
assert.equal(noticeText(), '已暂停全部');
S.snapshot = statePayload({ snapshot: { paused: true } }).snapshot;
await UI.togglePause();
assert.equal(noticeText(), '', '继续后应清掉暂停提醒');

UI.notify('复制成功');
assert.equal(noticeText(), '复制成功');
document.getElementById('notice-close').click();
assert.equal(noticeText(), '');
assert.equal(document.getElementById('notice').hidden, true);
""")

    def test_行内红字在排队或处理中不残留(self):
        run_checks(r"""
UI.bindEvents();
const failedAlbum = over => albumPayload({
  total: 1, total_filtered: 1, counts: { pending: 0, downloading: 0, done: 0, failed: 1, exported: 0, skipped: 0 },
  files: [fileItem(0, Object.assign({ status: 'failed', last_error: '连接超时' }, over || {}))]
});
let current = failedAlbum();
route(path => isState(path) ? statePayload({ next: 2 }) : current);
await UI.openAlbum('abc');
const row = document.getElementById('files').children[0];
const statusCell = row.children[5];
const stateLine = statusCell.children[0];
const detail = statusCell.children[1];
const errorBox = statusCell.children[2];
const retry = statusCell.children[3].children[0];
assert.ok(stateLine.children[1].className.includes('error'), '失败时应显示红字');
assert.equal(detail.hidden, false);
assert.equal(errorBox.hidden, false);
assert.equal(retry.hidden, false, '失败文件应显示重试');
errorBox.open = true;

current = failedAlbum({ queued: true });
await UI.loadAlbum('queued');
assert.ok(!stateLine.children[1].className.includes('error'), '排队时不应保留旧错误红字');
assert.equal(detail.hidden, true);
assert.equal(errorBox.hidden, true);
assert.equal(errorBox.open, false, '红字消失时应收起错误详情');
assert.equal(retry.hidden, true, '排队中即使有 last_error 也不显示重试');
assert.ok(!row.textContent.includes('连接超时'));

current = failedAlbum({ active: true });
await UI.loadAlbum('active');
assert.ok(row.textContent.includes('下载中'));
assert.equal(detail.hidden, true);
assert.equal(retry.hidden, true, '处理中不显示单条重试');
""")

    def test_排队状态区分暂停与限速冷却(self):
        run_checks(r"""
const queued = { queued: true, lane: 'image', status: 'pending' };
S.snapshot = { paused: true };
assert.equal(UI.statusText(queued), '已暂停（排队中）');
S.snapshot = { paused: false, gate: { cooling: true, until: Date.now() / 1000 + 10 } };
assert.equal(UI.statusText(queued), '限速冷却中');
S.snapshot = { paused: false, lanes: { image: { cooldown_until: Date.now() / 1000 + 5 } } };
assert.equal(UI.statusText(queued), '限速冷却中');
S.snapshot = { paused: false };
assert.equal(UI.statusText(queued), '等待处理');
""")

    def test_失败横幅可忽略且自动暂停忽略走后端(self):
        run_checks(r"""
UI.bindEvents();
const albums = failed => [{ id: 'abc', album_id: 'abc', title: '测试相册', total: 10,
  status: '有失败', percent: 0, failed, queued: 0 }];
let payload = statePayload({ next: 2, albums: albums(3) });
route(path => isState(path) ? payload : {});
await UI.refresh();
const banner = document.getElementById('banner');
assert.equal(banner.hidden, false);
assert.ok(document.getElementById('banner-text').textContent.includes('有 3 个文件失败'));

document.getElementById('banner-dismiss').click();
await sleep(20);
assert.equal(banner.hidden, true, '忽略后当前失败数不变时应隐藏');

payload = statePayload({ next: 3, albums: albums(3) });
await UI.refresh();
assert.equal(banner.hidden, true, '失败数不变时保持忽略');

payload = statePayload({ next: 4, albums: albums(5) });
await UI.refresh();
assert.equal(banner.hidden, false, '失败数变化后重新提示');
assert.ok(document.getElementById('banner-text').textContent.includes('有 5 个文件失败'));

let dismissed = false;
let queued = 0;
route((path, body) => {
  if (path === '/api/queue/dismiss-pause') { dismissed = true; return { message: '已忽略自动暂停' }; }
  return statePayload({ next: 5, albums: albums(0), snapshot: {
    paused: true, pause_kind: 'failures', pause_reason: '连续失败，已暂停', active: [], queued
  } });
});
await UI.refresh();
document.getElementById('banner-dismiss').click();
await sleep(30);
assert.equal(dismissed, true, '队列为空的自动暂停应调用 dismiss-pause');

// 还有排队中的任务时，自动暂停不能被“忽略”掉。
queued = 1;
dismissed = false;
await UI.refresh();
assert.equal(document.getElementById('banner-dismiss').hidden, true, '有排队时隐藏忽略按钮');
document.getElementById('banner-dismiss').click();
await sleep(30);
assert.equal(dismissed, false, '有排队时不得调用 dismiss-pause');
""")

    def test_重试失败在暂停时提示继续(self):
        run_checks(r"""
UI.bindEvents();
route((path, body) => {
  if (path === '/api/albums/abc/retry-failed') return { enqueued: 1, message: '已提交重试' };
  return detailResponder({
    total: 2,
    counts: { pending: 1, downloading: 0, done: 0, failed: 1, exported: 0, skipped: 0 },
    files: [fileItem(0, { status: 'failed', last_error: '连接超时' })]
  })(path);
});
await UI.openAlbum('abc');
S.snapshot = statePayload({ snapshot: { paused: true } }).snapshot;
document.getElementById('retry-failed').click();
await sleep(40);
assert.ok(noticeText().includes('已提交重试'), noticeText());
assert.ok(noticeText().includes('队列已暂停'), noticeText());
assert.ok(noticeText().includes('继续'), noticeText());
""")

    def test_查看失败会校验相册确实有失败(self):
        run_checks(r"""
route(path => {
  if (isState(path)) return statePayload({ next: 2 });
  if (path.startsWith('/api/albums/good')) return albumPayload({ album_id: 'good', title: '可用相册' });
  return albumPayload({ album_id: 'other', title: '其他相册' });
});
S.albums = [{ id: 'bad', album_id: 'bad', failed: 0 }, { id: 'good', album_id: 'good', failed: 2 }];
S.snapshot = { recent_failures: [{ album_id: 'missing' }] };
await UI.showFailed();
assert.equal(S.albumId, 'good', '近期失败指向的相册不存在时应回退到有失败的相册');
assert.equal(S.filter, 'failed');
""")

    def test_切相册清空检查结果与批量摘要(self):
        run_checks(r"""
route(detailResponder({}));
document.getElementById('check-result').textContent = '旧的检查结果';
document.getElementById('check-box').hidden = false;
document.getElementById('copy-fallback').hidden = false;
document.getElementById('copy-fallback').value = '旧链接';
UI.toggleBatchMode(true);
document.getElementById('batch-summary').textContent = '旧的导入摘要';
UI.toggleBatchMode(false);
assert.equal(document.getElementById('batch-summary').textContent, '', '关闭批量导入应清空摘要');

await UI.openAlbum('abc');
assert.equal(document.getElementById('check-result').textContent, '', '切相册应清空检查结果');
assert.equal(document.getElementById('check-box').hidden, true);
assert.equal(document.getElementById('copy-fallback').hidden, true);
assert.equal(document.getElementById('copy-fallback').value, '');
""")

    def test_轮询中收到的刷新请求会在本轮结束后补拉(self):
        run_checks(r"""
const realFetch = global.fetch;
let release = null;
const blocked = new Promise(resolve => { release = resolve; });
let calls = 0;
global.fetch = async (path, options) => {
  if (path.startsWith('/api/state')) {
    calls += 1;
    const current = calls;
    if (current === 1) await blocked;
    return { ok: true, status: 200, json: async () => statePayload({ next: current }) };
  }
  return { ok: true, status: 200, json: async () => ({}) };
};
try {
  const first = UI.refresh();
  await sleep(10);
  await UI.refresh();
  await sleep(10);
  assert.equal(S.polling, true, '第一轮应仍在进行');
  release();
  await first;
  assert.ok(calls >= 2, '轮询中的刷新请求不得丢帧：' + calls);
  assert.equal(S.since, 2);
} finally {
  global.fetch = realFetch;
}
""")

    def test_活跃卡片按_work_id_复用节点(self):
        run_checks(r"""
const activeSnap = (bytes, speed) => statePayload({ next: 2, snapshot: {
  active: [{ work_id: 1, album_id: 'abc', file_id: 'f0', name: '文件 0.jpg',
    action: 'download', lane: 'image', bytes, total: 1024, speed }]
} });
route(path => isState(path) ? activeSnap(512, 100) : albumPayload({}));
await UI.refresh();
const list = document.getElementById('active-list');
const card = list.children[0];
assert.ok(card.textContent.includes('50%'), card.textContent);

route(path => isState(path) ? activeSnap(1024, 0) : albumPayload({}));
await UI.refresh();
assert.equal(list.children[0], card, '同一 work_id 应复用卡片节点，避免丢失焦点');
assert.ok(card.textContent.includes('100%'), card.textContent);
assert.equal(list.children.length, 1);
""")

    def test_冷却与试探进度优先读取_gate(self):
        run_checks(r"""
const realNow = Date.now;
let clock = 1700000000000;
Date.now = () => clock;
const lanes = {
  image: { setting: 2, effective: 2 },
  video: { setting: 1, effective: 1 }
};
try {
  UI.renderCooldown({ gate: {
    cooling: true, until: 1700000100, started_at: 1699999950, streak: 2, pause_after: 4
  }, lanes });
  assert.ok(document.getElementById('cooldown-text').textContent.includes('冷却至'));
  assert.ok(document.getElementById('cooldown-note').textContent.includes('已连续限速 2/4 次'));
  assert.equal(document.getElementById('cooldown-bar').hidden, false);
  assert.equal(document.getElementById('cooldown-bar').value, 33, '用 started_at→until 计算进度');

  UI.renderCooldown({ gate: {
    cooling: false, probe: true, until: null, streak: 2, pause_after: 4
  }, lanes });
  assert.equal(document.getElementById('cooldown-text').textContent, '试探中（单文件测试恢复）');
  assert.equal(document.getElementById('cooldown-bar').hidden, true);
} finally {
  Date.now = realNow;
}
""")

    def test_死节点健康条显示并可立即重连(self):
        run_checks(r"""
UI.bindEvents();
let hit = false;
let payload = statePayload({ next: 2, snapshot: { host_health: [
  { host: 'cdn1.example', remaining: 42 },
  { host: 'cdn2.example', remaining: 7 }
] } });
route((path, body) => {
  if (path === '/api/hosts/clear') { hit = true; return { message: '已清除无响应节点' }; }
  return payload;
});
await UI.refresh();
const box = document.getElementById('host-health');
assert.equal(box.hidden, false);
const text = document.getElementById('host-health-text').textContent;
assert.ok(text.includes('cdn1.example'), text);
assert.ok(text.includes('42 秒'), text);

document.getElementById('host-health-retry').click();
await sleep(40);
assert.equal(hit, true, '立即重连应调用 hosts/clear');
assert.ok(noticeText().includes('已清除无响应节点'), noticeText());

payload = statePayload({ next: 3 });
await UI.refresh();
assert.equal(box.hidden, true, '没有死节点时隐藏健康条');
""")

    def test_全局队列抽屉展示并可取消排队(self):
        run_checks(r"""
UI.bindEvents();
let cancelled = null;
route((path, body) => {
  if (path === '/api/queue') {
    return { items: [{ album_id: 'abc', file_id: 'f1', name: 'a.jpg', lane: 'image', album_title: '测试相册' }], total: 250 };
  }
  if (path === '/api/albums/abc/cancel-queue') { cancelled = body; return { message: '已取消 1 个排队中的文件' }; }
  return statePayload({ next: 2 });
});
await UI.openQueueDrawer();
assert.equal(document.getElementById('queue-drawer').hidden, false);
const rows = document.getElementById('queue-list').children;
assert.equal(rows.length, 1);
assert.ok(rows[0].textContent.includes('a.jpg'), rows[0].textContent);
const queueStatus = document.getElementById('queue-status').textContent;
assert.ok(queueStatus.includes('250'), queueStatus);
assert.ok(queueStatus.includes('仅显示前 200 条'), queueStatus);

rows[0].children[2].click();
await sleep(40);
assert.deepEqual(cancelled, { file_ids: ['f1'] });
assert.ok(noticeText().includes('已取消 1 个排队中的文件'), noticeText());

UI.closeQueueDrawer();
assert.equal(document.getElementById('queue-drawer').hidden, true);
""")

    def test_失败原因芯片可按原因筛选并再次取消(self):
        run_checks(r"""
UI.bindEvents();
const paths = [];
route(path => {
  if (isState(path)) return statePayload({ next: 2 });
  paths.push(path);
  return detailResponder({
    total: 10,
    error_summary: [{ reason: '服务器繁忙（503）', count: 3 }]
  })(path);
});
await UI.openAlbum('abc');
assert.equal(document.getElementById('error-summary').hidden, false);

document.getElementById('error-summary-list').children[0].click();
await sleep(40);
assert.equal(S.filter, 'failed');
assert.equal(S.reasonFilter, '服务器繁忙（503）');
const filtered = decodeURIComponent(paths[paths.length - 1]);
assert.ok(filtered.includes('filter=failed'), filtered);
assert.ok(filtered.includes('reason=服务器繁忙（503）'), filtered);
assert.ok(document.getElementById('error-summary-list').children[0].className.includes('error-chip-active'));

document.getElementById('error-summary-list').children[0].click();
await sleep(40);
assert.equal(S.reasonFilter, '', '再次点击应取消原因筛选');
const cleared = decodeURIComponent(paths[paths.length - 1]);
assert.ok(!cleared.includes('reason='), cleared);
""")

    def test_运行检查后清空原因筛选(self):
        run_checks(r"""
UI.bindEvents();
let checked = null;
route((path, body) => {
  if (path === '/api/albums/abc/check') {
    checked = body;
    return { completed: [], missing: [], mismatched: [], unverified: [] };
  }
  return detailResponder({ total: 3 })(path);
});
await UI.openAlbum('abc');
S.filter = 'failed';
S.reasonFilter = '连接超时';
S.page = 2;
document.getElementById('folder-input').value = 'D:/外部下载';
await UI.runCheck();
assert.deepEqual(checked, { folder: 'D:/外部下载' });
assert.equal(S.reasonFilter, '', '检查后应回到全部失败文件');
assert.equal(S.filter, 'failed');
assert.equal(S.page, 1);
""")

    def test_设置错误显示在抽屉内状态行(self):
        run_checks(r"""
UI.bindEvents();
route(path => path === '/api/settings' ? new Error('配置文件损坏') : statePayload({}));
await UI.openSettings();
const status = document.getElementById('settings-status');
assert.ok(status.textContent.includes('读取设置失败'), status.textContent);
assert.ok(status.className.includes('error'), status.className);
assert.equal(noticeText(), '', '设置错误不应写到被抽屉遮住的顶部提示');

await UI.saveSettings();
assert.ok(status.textContent.includes('请填写下载目录'), status.textContent);
assert.ok(status.className.includes('error'));
""")
