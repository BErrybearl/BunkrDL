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
assert.ok(document.getElementById('notice').textContent.includes('成功 1 个'));

await UI.refreshAlbum('abc', '测试相册');
assert.equal(document.getElementById('notice').textContent, '相册「测试相册」共 120 个文件，新增 20 个');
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
assert.equal(document.getElementById('notice').textContent, '本地服务已停止，可关闭此标签页');
assert.equal(S.pollTimer, 0, '停止服务后不得再排轮询');
assert.equal(document.getElementById('pause').disabled, true);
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
assert.ok(document.getElementById('notice').textContent.includes('至少一条链接'));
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
