"""Loopback-only JSON API with static UI assets and paged album views."""
from __future__ import annotations

import importlib
import json
import math
import re
import select
import socket
import socketserver
import threading
import time
import webbrowser
from dataclasses import asdict, is_dataclass, replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlsplit

from . import messages
from .config import (Config, EDITABLE_CONFIG_KEYS, _validate_overrides, config_path,
                     load_config, save_config_overrides)
from .models import Album, BunkrError, ChallengeRequired, JobBusy, RateLimited, STATUSES
from .names import unique_names
from .worktypes import Busy

_BODY_LIMIT = 524288
_LINK_PATH = re.compile(r"/(a|f|v|i|d)/([A-Za-z0-9_-]+)/?")
STATIC_DIR = Path(__file__).resolve().parent / "static"
_CSP = ("default-src 'none'; script-src 'self'; style-src 'self'; "
        "img-src 'self' data:; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'")
# 静态资源严格白名单：只服务这两个文件，其余 /static/... 一律 404。
_STATIC_ROUTES = {
    "/static/app.css": ("app.css", "text/css; charset=utf-8"),
    "/static/app.js": ("app.js", "application/javascript; charset=utf-8"),
}
_ALBUM_FILTERS = frozenset({'all', 'image', 'video', 'unfinished', 'failed', 'exported', 'done', 'skipped'})
_ALBUM_SORTS = frozenset({'', 'name', 'size', 'status'})
_STATUS_RANK = {status: rank for rank, status in
                enumerate(('pending', 'downloading', 'failed', 'exported', 'done', 'skipped'))}
_SHUTDOWN_DELAY = 0.08
_CLOSE_GRACE = 2.0
_KEEPALIVE_PING = 10.0
# 超大正文只丢弃开头这一小段再关连接，绝不把几 GB 的请求体读完。
_DRAIN_LIMIT = 1048576
_DRAIN_GRACE = 1.0
# 同时处理的普通 HTTP 连接上限，防止本机端口被大量连接耗尽。
_MAX_CONNECTIONS = 32
# 保持页面打开的 SSE 长连接单独计数，避免多标签页占满普通请求槽位。
_MAX_SSE_CONNECTIONS = 16
_SLOT_WAIT = 20.0
# 分页与搜索的合理上界：避免明显越界的参数打到数据库。
_MAX_PAGE = 100000
_MAX_SEARCH = 200
# 失败原因可能带较长的节点/错误原文，但仍限制大小避免异常参数。
_MAX_REASON = 1000

# 静态前端尚未随本次安装提供时的占位页：只保证能打开，不做任何操作。
_PAGE_FALLBACK = """<!doctype html>
<html lang="zh-CN">
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Bunkr 相册下载</title></head>
<body><h1>Bunkr 相册下载</h1>
<p>本地页面资源尚未就绪，请重新安装或更新程序后再打开。</p></body>
</html>
"""


def load_page() -> str:
    """Read the static page; a plain placeholder keeps older installs working."""
    try:
        return (STATIC_DIR / "index.html").read_text(encoding="utf-8")
    except OSError:
        return _PAGE_FALLBACK


PAGE = load_page()

# GET / 的 HTML 缓存：按文件路径与修改时间判定，避免每个请求都读盘。
_PAGE_CACHE = {"key": None, "text": _PAGE_FALLBACK}


def page_html() -> str:
    """Return the main page HTML, re-reading the file only when it changed."""
    path = STATIC_DIR / "index.html"
    try:
        info = path.stat()
        key = (str(path), info.st_mtime_ns, info.st_size)
    except OSError:
        _PAGE_CACHE["key"] = None
        return _PAGE_FALLBACK
    if _PAGE_CACHE["key"] != key:
        try:
            text = path.read_text(encoding="utf-8")
        except OSError:
            _PAGE_CACHE["key"] = None
            return _PAGE_FALLBACK
        _PAGE_CACHE["key"], _PAGE_CACHE["text"] = key, text
    return _PAGE_CACHE["text"]


class _CoolingDown(Exception):
    """The shared IP-wide cooldown forbids any album request right now."""

    def __init__(self, seconds: int):
        super().__init__(f"网站正在限速，建议等待 {seconds} 秒后再添加相册")
        self.seconds = seconds


def _album_target(value, config):
    parts = urlsplit(value)
    match = _LINK_PATH.fullmatch(parts.path)
    if match:
        kind, slug = match.groups()
        ident = slug if kind == "a" else "file-" + slug
    elif re.fullmatch(r"[A-Za-z0-9_-]+", value):
        ident = value
    else:
        raise ValueError("请输入相册链接、单文件链接或相册编号")
    if parts.scheme in ("http", "https") and parts.netloc:
        return ident, value
    if parts.scheme:
        raise ValueError("链接须使用 http 或 https")
    if parts.netloc:
        # 形如 //evil.example/a/x 的协议相对链接会静默改写主机，直接拒绝。
        raise ValueError("请输入完整的 http 或 https 相册链接")
    domain = config.domains[0].rstrip("/")
    if not domain.startswith(("http://", "https://")):
        domain = "https://" + domain
    path = f"/f/{ident[5:]}" if ident.startswith("file-") else f"/a/{ident}"
    return ident, domain + path


def _jsonable(value):
    if is_dataclass(value) and not isinstance(value, type):
        return asdict(value)
    if isinstance(value, Path):
        return str(value)
    raise TypeError("无法转换操作结果")


def _file_error(text):
    if not text or re.search(r"[\u3400-\u9fff]", text):
        return text
    lowered = text.lower()
    kind = next((kind for words, kind in (
        (("maintenance",), "maintenance"), (("not found", "404"), "not_found"),
        (("challenge",), "challenge"), (("429", "503", "rate limit"), "rate_limited"),
        (("timeout", "connection", "transient"), "transient"),
        (("size", "incomplete"), "size_mismatch"))
        if any(word in lowered for word in words)), "other")
    return messages.describe_error(kind, text)


def _link_valid(record):
    return (record.status == "exported" and bool(record.link_url)
            and record.link_expires is not None and math.isfinite(record.link_expires)
            and record.link_expires > time.time())


def _error_text(exc):
    """One-line Chinese reason for a single failed item; never internal detail."""
    text = str(exc).strip()
    if isinstance(exc, BunkrError):
        return messages.describe_error(messages.error_kind(exc), text) or "添加失败，请稍后重试"
    if isinstance(exc, (ValueError, TypeError, Busy)):
        return text or "链接或参数无效"
    return "添加失败，请检查链接、网络和程序状态"


# ---- 旧测试用 FakeStore 没有分页接口时，按同等语义在内存里过滤/排序/分页 ----
def _matches_filter(record, filter_by, search):
    if filter_by == "image":
        ok = record.kind != "video"
    elif filter_by == "video":
        ok = record.kind == "video"
    elif filter_by == "unfinished":
        ok = record.status not in ("done", "skipped")
    elif filter_by == "all":
        ok = True
    else:
        ok = record.status == filter_by
    if ok and search:
        ok = search.casefold() in (record.name or "").casefold()
    return ok


def _filtered(records, filter_by, search):
    if filter_by not in _ALBUM_FILTERS:
        raise ValueError("未知的文件筛选条件")
    if not isinstance(search, str):
        raise ValueError("搜索词须为字符串")
    return [record for record in records if _matches_filter(record, filter_by, search)]


def _fallback_ids(records, filter_by, search):
    return [record.file_id for record in _filtered(records, filter_by, search)]


def _fallback_query(records, filter_by, search, sort_by, sort_dir, page, page_size):
    matched = _filtered(records, filter_by, search)
    if sort_by:
        if sort_by == "name":
            key = lambda r: (r.name or "").casefold()
        elif sort_by == "size":
            key = lambda r: r.size or 0
        elif sort_by == "status":
            key = lambda r: _STATUS_RANK.get(r.status, 9)
        else:
            raise ValueError("未知的文件排序条件")
        matched = sorted(matched, key=lambda r: (r.name or "").casefold())
        # 稳定排序：先按名称定下同值顺序，再按方向排主键，与 SQL 一致。
        matched.sort(key=key, reverse=sort_dir < 0)
    page_size = max(1, min(page_size, 500))
    total = len(matched)
    pages = max(1, (total + page_size - 1) // page_size)
    page = max(1, min(page, pages))
    start = (page - 1) * page_size
    return {"items": matched[start:start + page_size], "total_filtered": total,
            "page": page, "page_size": page_size, "pages": pages}


def _album_kind_counts(store, ident, records=None):
    """图片 / 视频数量：优先用索引统计接口，旧 FakeStore 退回内存计数。"""
    getter = getattr(store, "album_kind_counts", None)
    if callable(getter):
        counts = getter(ident)
        if isinstance(counts, dict):
            return {"image": int(counts.get("image", 0) or 0),
                    "video": int(counts.get("video", 0) or 0)}
    source = store.list_files(ident) if records is None else records
    return {"image": sum(1 for r in source if r.kind != "video"),
            "video": sum(1 for r in source if r.kind == "video")}


def _album_error_summary(store, ident, records=None, limit=5):
    """失败原因按原因分组取前几条；reason 一律转成中文提示。"""
    getter = getattr(store, "album_error_summary", None)
    if callable(getter):
        # 多发一些再按中文原因合并，否则不同原文归到同一提示时计数会偏小。
        rows = getter(ident, limit=50)
    else:
        source = store.list_files(ident) if records is None else records
        counts = {}
        for record in source:
            if record.status == "failed" and record.last_error:
                counts[record.last_error] = counts.get(record.last_error, 0) + 1
        rows = [{"reason": reason, "count": count} for reason, count in counts.items()]
    merged = {}
    for row in rows or []:
        if not isinstance(row, dict):
            continue
        reason = _file_error(row.get("reason") or "")
        if not reason:
            continue
        merged[reason] = merged.get(reason, 0) + int(row.get("count") or 0)
    ordered = sorted(merged.items(), key=lambda item: -item[1])[:limit]
    return [{"reason": reason, "count": count} for reason, count in ordered]


def _album_query(params):
    """Parse and validate the paged album query string; bad input is a 400."""
    def single(name, default=None):
        values = params.get(name)
        if values is None:
            return default
        if len(values) != 1:
            raise ValueError(f"{name} 只能给一次")
        return values[0]

    page = single("page", "1")
    page_size = single("page_size", "100")
    filter_by = single("filter", "all")
    search = single("q", "")
    sort_by = single("sort", "")
    sort_dir = single("dir", "1")
    reason = single("reason")
    if reason is not None and len(reason) > _MAX_REASON:
        raise ValueError(f"reason 最多 {_MAX_REASON} 个字符")
    if not re.fullmatch(r"[1-9][0-9]*", page) or int(page) > _MAX_PAGE:
        raise ValueError(f"page 须为 1 至 {_MAX_PAGE} 的整数")
    if not re.fullmatch(r"[1-9][0-9]*", page_size) or int(page_size) > 500:
        raise ValueError("page_size 须为 1 至 500 的整数")
    if len(search) > _MAX_SEARCH:
        raise ValueError(f"q 最多 {_MAX_SEARCH} 个字符")
    if filter_by not in _ALBUM_FILTERS:
        raise ValueError("filter 须为 all、image、video、unfinished、failed、exported、done 或 skipped")
    if sort_by not in _ALBUM_SORTS:
        raise ValueError("sort 须为 name、size、status 或留空")
    if sort_dir not in ("1", "-1"):
        raise ValueError("dir 须为 1 或 -1")
    return {"page": int(page), "page_size": int(page_size), "filter_by": filter_by,
            "search": search, "sort_by": sort_by, "sort_dir": int(sort_dir),
            "reason": reason}


def make_server(config, store=None, host=None, port=None):
    host = config.web_host if host is None else host
    port = config.web_port if port is None else port
    if host not in ("127.0.0.1", "localhost"):
        raise ValueError("只允许绑定回环地址 127.0.0.1")
    if isinstance(port, bool) or not isinstance(port, int) or not 0 <= port <= 65535:
        raise ValueError("端口须为 0 至 65535 的整数")
    owned = store is None
    if owned:
        from .store import Store
        store = Store(config.state_db)
    coordinator = None
    try:
        flows = importlib.import_module(".flows", __package__)
        export = importlib.import_module(".export", __package__)
        Coordinator = importlib.import_module(".jobqueue", __package__).Coordinator
        from .resolver import BunkrClient
        coordinator = Coordinator(
            config, config.state_db, store,
            client_factory=lambda throttle, fail_fast=True: BunkrClient(
                config, throttle=throttle, fail_fast=fail_fast))
    except BaseException:
        if owned:
            store.close()
        raise

    # 导出链接的文件名映射按 (album_id, data_version) 轻量缓存：翻页无需整册重算。
    export_names_cache = {}
    export_names_lock = threading.Lock()
    # 每次显式失效递增；扫描/复用前记下代数，写缓存前校验没有变化。
    export_names_generation = 0

    def store_data_version():
        """SQLite per-connection data_version；测试假库没有该属性时返回 None。"""
        db = getattr(store, "_db", None)
        if db is None:
            return None
        lock = getattr(store, "_lock", None)
        try:
            if lock is not None:
                with lock:
                    row = db.execute("PRAGMA data_version").fetchone()
            else:
                row = db.execute("PRAGMA data_version").fetchone()
        except Exception:
            return None
        return row[0] if row is not None else None

    def invalidate_export_names(ident=None):
        nonlocal export_names_generation
        with export_names_lock:
            export_names_generation += 1
            if ident is None:
                export_names_cache.clear()
            else:
                export_names_cache.pop(ident, None)

    def export_names(ident):
        version = store_data_version()
        with export_names_lock:
            generation = export_names_generation
            cached = export_names_cache.get(ident)
        if cached is not None and cached[0] == version:
            return cached[1]
        # 优先复用 coordinator 里已计算好的整册文件名缓存（版本一致时）。
        shared = getattr(coordinator, "_names_by_album", None)
        if isinstance(shared, dict) and getattr(coordinator, "_names_data_version", None) == version:
            names = shared.get(ident)
            if isinstance(names, dict):
                with export_names_lock:
                    # 另一线程可能在扫描后已让相册写入生效并失效缓存。
                    if export_names_generation == generation:
                        export_names_cache[ident] = (version, names)
                return names
        # 整册扫描很慢；不持调度器锁。同进程写入由路由显式失效，外部提交靠版本号。
        names = unique_names(store.list_files(ident))
        with export_names_lock:
            if export_names_generation == generation:
                export_names_cache[ident] = (version, names)
        return names

    def add_one(value):
        """Resolve one album/file link and persist it; returns the add summary."""
        ident, url = _album_target(value, config)
        remaining = coordinator.cooldown_remaining()
        if remaining:
            # One shared cooldown for the exit IP: do not even send the album
            # request while it lasts.
            raise _CoolingDown(max(1, math.ceil(remaining)))

        def resolve():
            # Network parsing runs outside the scheduler lock.
            client = coordinator.new_client()
            try:
                match = _LINK_PATH.fullmatch(urlsplit(url).path)
                if match is None or match.group(1) == "a":
                    return client.get_album(url)
                item = client.get_file(url)
                return Album(ident, item.name, url, [item])
            finally:
                client.session.close()

        def persist(album):
            # Re-adding an album must not overwrite records that the scheduler
            # is still using; check by album id before persist.
            coordinator.ensure_album_idle(album.album_id)
            if hasattr(store, "upsert_album_diff"):
                diff = store.upsert_album_diff(album)
            else:
                before = {record.file_id for record in store.list_files(album.album_id)}
                store.upsert_album(album)
                current = {file.file_id for file in album.files}
                diff = {"total": len(album.files),
                        "added": len(current - before), "existing": len(current & before)}
            store.set_album_hidden(album.album_id, False)
            # 显式失效放在 mutate 返回之后：调度器此时已清掉 _names_by_album，
            # 并发详情请求不会从旧缓存写回过期文件名。
            flows.album_dest(config, album, store=store)
            return {"album_id": album.album_id, "title": album.title,
                    "total": diff["total"], "new_files": diff["added"]}

        album = resolve()
        result = coordinator.mutate(lambda: persist(album))
        invalidate_export_names(result["album_id"])
        return result

    def queued_ids(ident):
        """排队中的文件 id：优先按相册查询，接口缺失时退回整表扫描。"""
        getter = getattr(store, "queued_file_ids", None)
        if callable(getter):
            try:
                return set(getter(ident))
            except Exception:
                pass
        return {item.file_id for item in store.list_work_items()
                if item.album_id == ident and item.state == "queued"}

    def album_header(ident):
        """相册标题与链接：优先走轻量接口，避免为翻页整册加载文件。"""
        getter = getattr(store, "get_album_meta", None)
        meta = None
        if callable(getter):
            try:
                meta = getter(ident)
            except Exception:
                meta = None
        if meta is not None:
            if isinstance(meta, dict):
                title, url = meta.get("title"), meta.get("url")
            else:
                title, url = getattr(meta, "title", None), getattr(meta, "url", None)
            if isinstance(title, str) and isinstance(url, str):
                return title, url
        album = store.get_album(ident)
        if album is None:
            return None
        return album.title, album.url

    def busy_ids(ident):
        """Files the user cannot change in place: queued or being processed."""
        active = {item["file_id"] for item in coordinator.snapshot().get("active") or []
                  if item.get("album_id") == ident}
        return active | queued_ids(ident)

    def matching_ids(ident, spec):
        if not isinstance(spec, dict):
            raise ValueError("select_matching 须为对象")
        unknown = set(spec) - {"filter", "q", "reason"}
        if unknown:
            raise ValueError("select_matching 只支持 filter、q 和 reason")
        filter_by = spec.get("filter", "all")
        search = spec.get("q", "")
        reason = spec.get("reason", "")
        if not isinstance(filter_by, str) or filter_by not in _ALBUM_FILTERS:
            raise ValueError("filter 须为 all、image、video、unfinished、failed、exported、done 或 skipped")
        if not isinstance(search, str):
            raise ValueError("q 须为字符串")
        if len(search) > _MAX_SEARCH:
            raise ValueError(f"q 最多 {_MAX_SEARCH} 个字符")
        if not isinstance(reason, str):
            raise ValueError("reason 须为字符串")
        if len(reason) > _MAX_REASON:
            raise ValueError(f"reason 最多 {_MAX_REASON} 个字符")
        if hasattr(store, "query_file_ids"):
            ids = store.query_file_ids(ident, filter_by=filter_by, search=search)
        else:
            ids = _fallback_ids(store.list_files(ident), filter_by, search)
        if reason and filter_by == "failed":
            # 数据库存错误原文，界面按中文提示筛选：只在失败集合内匹配提示。
            records = {record.file_id: record for record in store.list_files(ident)}
            ids = [i for i in ids
                   if i in records and _file_error(records[i].last_error) == reason]
        return ids

    def resolve_target_ids(body, ident, *, allow_empty=False, require_path=False):
        """统一解析 file_ids / select_matching 目标；两者互斥。"""
        has_ids, has_match = "file_ids" in body, "select_matching" in body
        if has_ids and has_match:
            raise ValueError("file_ids 与 select_matching 只能给一个")
        if has_match:
            ids = matching_ids(ident, body["select_matching"])
            if require_path:
                records = {record.file_id: record for record in store.list_files(ident)}
                ids = [i for i in ids if getattr(records.get(i), "local_path", None)]
            if not ids and not allow_empty:
                raise ValueError("当前筛选下没有可操作的文件")
            return ids
        ids = body.get("file_ids")
        if not isinstance(ids, list) or not ids or any(not isinstance(i, str) or not i for i in ids):
            raise ValueError("file_ids 须为非空文件 id 数组")
        ids = list(dict.fromkeys(ids))
        if hasattr(store, "get_file"):
            missing = [i for i in ids if store.get_file(ident, i) is None]
            if missing:
                raise ValueError("包含不属于此相册的文件")
        elif set(ids) - {r.file_id for r in store.list_files(ident)}:
            raise ValueError("包含不属于此相册的文件")
        return ids

    def mutable_ids(body, ident, *, require_path=False):
        """批量就地操作前跳过排队中和正在处理的文件。"""
        ids = resolve_target_ids(body, ident, require_path=require_path)
        if "select_matching" in body:
            blocked = busy_ids(ident)
            ids = [i for i in ids if i not in blocked]
            if not ids:
                raise ValueError("当前筛选下没有可操作的文件")
        return ids

    def settings_payload():
        data = {key: getattr(config, key) for key in sorted(EDITABLE_CONFIG_KEYS)}
        # 顶栏的并发快捷选择是运行态真相：设置抽屉只提交用户改过的项，
        # 未提交的通道不能被 config 里的旧值悄悄改回去。
        try:
            lanes = coordinator.snapshot().get("lanes") or {}
        except Exception:
            lanes = {}
        for lane in ("image", "video"):
            lane_data = lanes.get(lane) if isinstance(lanes, dict) else None
            setting = lane_data.get("setting") if isinstance(lane_data, dict) else None
            if isinstance(setting, int) and not isinstance(setting, bool):
                data[f"{lane}_concurrency"] = setting
        data["config_path"] = str(config_path())
        data["state_db"] = str(config.state_db)
        # 前端据此区分“已覆盖的设置”和“默认值”。
        data["defaults"] = {key: getattr(Config(), key) for key in sorted(EDITABLE_CONFIG_KEYS)}
        return data

    def album_title(ident):
        getter = getattr(store, "get_album_meta", None)
        if callable(getter):
            try:
                meta = getter(ident)
            except Exception:
                meta = None
            if isinstance(meta, dict):
                return meta.get("title")
            if meta is not None:
                return getattr(meta, "title", None)
        album = store.get_album(ident)
        return album.title if album is not None else None

    def file_name(ident, file_id):
        getter = getattr(store, "get_file", None)
        if callable(getter):
            try:
                record = getter(ident, file_id)
            except Exception:
                record = None
            if record is not None:
                return record.name
        try:
            records = store.list_files(ident)
        except Exception:
            records = []
        record = next((r for r in records if r.file_id == file_id), None)
        return record.name if record is not None else file_id

    def queue_items(limit=200):
        """Queue rows with album title and file name filled for the page."""
        getter = getattr(coordinator, "list_queue", None)
        if callable(getter):
            rows = getter(limit=limit)
        else:
            rows = store.list_work_items()
        if isinstance(rows, dict):
            rows = rows.get("items") or []
        rows = list(rows or [])[:limit]
        titles, names = {}, {}
        items = []
        for row in rows:
            if is_dataclass(row) and not isinstance(row, type):
                data = asdict(row)
            elif isinstance(row, dict):
                data = dict(row)
            else:
                continue
            ident = data.get("album_id")
            file_id = data.get("file_id")
            if not data.get("album_title") and ident:
                if ident not in titles:
                    titles[ident] = album_title(ident)
                data["album_title"] = titles[ident] or ident
            if not data.get("name") and ident and file_id:
                key = (ident, file_id)
                if key not in names:
                    names[key] = file_name(ident, file_id)
                data["name"] = names[key]
            items.append(data)
        return items

    def queued_work():
        """Queued work rows, accepting the older store without a states argument."""
        try:
            rows = store.list_work_items("queued")
        except TypeError:
            rows = store.list_work_items()
        return [row for row in rows if getattr(row, "state", "queued") == "queued"]

    def prune_failures(ident, ids):
        prune = getattr(coordinator, "prune_failure", None)
        if callable(prune):
            prune(ident, list(ids))

    def host_health_snapshot():
        return coordinator.snapshot().get("host_health") or []

    class Handler(BaseHTTPRequestHandler):
        timeout = 30
        protocol_version = "HTTP/1.1"

        def log_message(self, format, *args):
            pass

        def send_data(self, status, data, content_type="application/json; charset=utf-8"):
            if isinstance(data, bytes):
                body = data
            else:
                text = data if isinstance(data, str) else json.dumps(
                    data, ensure_ascii=False, default=_jsonable, allow_nan=False)
                body = text.encode("utf-8")
            close = bool(self.close_connection)
            try:
                self.send_response(status)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Cache-Control", "no-store")
                self.send_header("X-Content-Type-Options", "nosniff")
                self.send_header("Content-Security-Policy", _CSP)
                self.send_header("Connection", "close" if close else "keep-alive")
                self.end_headers()
                self.wfile.write(body)
            except OSError:
                self.close_connection = True

        def safe_host(self):
            values = self.headers.get_all("Host", [])
            if len(values) != 1 or not re.fullmatch(
                    r"(?:127\.0\.0\.1|localhost)(?::[0-9]{1,5})?", values[0], re.I):
                self.close_connection = True
                self.send_data(403, {"error": "只接受本机 Host 请求"})
                return False
            return True

        def safe_request(self):
            if not self.safe_host():
                return False
            try:
                path = unquote(urlsplit(self.path).path)
            except ValueError as exc:
                self.close_connection = True
                self.fail(exc)
                return False
            if not path.startswith("/api/"):
                return True
            origins = self.headers.get_all("Origin", [])
            fetch_sites = self.headers.get_all("Sec-Fetch-Site", [])
            allowed = {f"http://{host}:{server.server_port}" for host in ("127.0.0.1", "localhost")}
            if (any(value.strip().lower() == "cross-site" for value in fetch_sites)
                    or (origins and (len(origins) != 1 or origins[0] not in allowed))):
                self.close_connection = True
                self.send_data(403, {"error": "只接受本机同源 API 请求"})
                return False
            return True

        def parse_request(self):
            if not super().parse_request():
                return False
            # 槽位要等请求行解析完才知道是不是 SSE 保活连接。
            if not self._counted and not self.acquire_request_slot():
                return False
            return self.safe_request()

        def handle_expect_100(self):
            # 在允许客户端发送正文前校验请求头。
            return self.safe_request() and super().handle_expect_100()

        def fail(self, exc):
            if getattr(exc, "winerror", None) == 1909:
                raise exc
            if isinstance(exc, _CoolingDown):
                self.send_data(429, {"error": str(exc), "retry_after": exc.seconds})
            elif isinstance(exc, Busy):
                self.send_data(409, {"error": str(exc) or "文件正在排队或处理中，请稍后再操作"})
            elif isinstance(exc, JobBusy):
                self.send_data(409, {"error": "另一个任务正在运行，请稍后再操作"})
            elif isinstance(exc, (ValueError, TypeError, UnicodeError, KeyError)):
                self.send_data(400, {"error": f"参数错误：{exc}"})
            elif isinstance(exc, BunkrError):
                self.send_data(502, {"error": messages.describe_error(messages.error_kind(exc), str(exc))})
            else:
                self.send_data(500, {"error": "操作失败，请检查路径、权限和程序状态"})

        def since(self):
            values = parse_qs(urlsplit(self.path).query, keep_blank_values=True).get("since", ["0"])
            if len(values) != 1 or not re.fullmatch(r"[0-9]+", values[0]):
                raise ValueError("since 须为非负整数且只能给一次")
            return int(values[0])

        def setup(self):
            self._counted = False
            self._slot_kind = None
            self._entered = False
            super().setup()
            # 连接登记与在途计数先做好，异常请求也要能正常收尾。
            self._entered = True
            server.add_connection(self.connection)
            server.enter()

        def is_keepalive_request(self):
            try:
                return unquote(urlsplit(self.path).path) == "/api/keepalive"
            except (AttributeError, TypeError, ValueError):
                return False

        def acquire_request_slot(self):
            # 保活长连接使用独立槽位，不和普通 API 请求抢并发名额。
            keepalive = self.is_keepalive_request()
            acquired = (server.acquire_sse_slot() if keepalive
                        else server.acquire_slot())
            if not acquired:
                # 并发名额排队超时：直接断开，不占着处理线程。
                self.close_connection = True
                try:
                    self.connection.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                return False
            self._counted = True
            self._slot_kind = "sse" if keepalive else "http"
            return True

        def finish(self):
            try:
                super().finish()
            finally:
                if self._counted:
                    self._counted = False
                    if self._slot_kind == "sse":
                        server.sse_slots.release()
                    else:
                        server.slots.release()
                if self._entered:
                    self._entered = False
                    server.discard_connection(self.connection)
                    server.leave()

        def do_GET(self):
            try:
                parts = urlsplit(self.path)
                path = unquote(parts.path)
                if path in ("/", "/index.html"):
                    server.touch_activity()
                    self.send_data(200, page_html(), "text/html; charset=utf-8")
                elif path.startswith("/static/"):
                    server.touch_activity()
                    self.send_static(path)
                elif path == "/api/keepalive":
                    self.keepalive()
                elif path == "/api/state":
                    server.touch_activity()
                    self.state()
                elif path == "/api/settings":
                    server.touch_activity()
                    self.send_data(200, settings_payload())
                elif path == "/api/queue":
                    server.touch_activity()
                    items = queue_items()
                    snap = coordinator.snapshot()
                    try:
                        total = max(len(items), int((snap or {}).get("queued") or 0))
                    except (AttributeError, TypeError, ValueError):
                        total = len(items)
                    self.send_data(200, {"items": items, "total": total})
                else:
                    server.touch_activity()
                    match = re.fullmatch(r"/api/albums/([A-Za-z0-9_-]+)", path)
                    if match:
                        self.album_detail(match[1], parse_qs(parts.query, keep_blank_values=True))
                    else:
                        self.send_data(404, {"error": "地址不存在"})
            except Exception as exc:
                self.fail(exc)

        def keepalive(self):
            self.close_connection = True
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Connection", "close")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Content-Security-Policy", _CSP)
            self.end_headers()
            server.client_connected()
            try:
                self.wfile.write(b": connected\n\n")
                self.wfile.flush()
                next_ping = time.monotonic() + server.keepalive_ping
                while not server.idle_stop.is_set():
                    wait = min(0.25, max(0.05, next_ping - time.monotonic()))
                    readable, _, _ = select.select([self.connection], [], [], wait)
                    if readable and not self.connection.recv(1, socket.MSG_PEEK):
                        break
                    now = time.monotonic()
                    if now >= next_ping:
                        self.wfile.write(b": ping\n\n")
                        self.wfile.flush()
                        next_ping = now + server.keepalive_ping
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass
            finally:
                server.client_disconnected()

        def send_static(self, path):
            entry = _STATIC_ROUTES.get(path)
            if entry is None:
                self.send_data(404, {"error": "地址不存在"})
                return
            name, content_type = entry
            try:
                body = (STATIC_DIR / name).read_bytes()
            except OSError:
                self.send_data(404, {"error": "地址不存在"})
                return
            self.send_data(200, body, content_type)

        def state(self):
            since = self.since()
            snap = coordinator.snapshot()
            batch = coordinator.events(since)
            gate = snap.get("gate") or {}
            cooling = bool(gate.get("cooling")) if isinstance(gate, dict) else False
            albums = []
            for summary in store.list_albums():
                counts = summary.counts
                total = sum(counts.values())
                active = any(a["album_id"] == summary.album_id for a in snap["active"])
                queued = snap["queued_by_album"].get(summary.album_id, 0)
                status = ("进行中" if active else "已暂停" if snap["paused"] and queued else
                          "冷却中" if cooling and queued and not snap["paused"] else
                          "排队中" if queued else "有失败" if counts.get("failed", 0) else
                          "已完成" if total and counts.get("done", 0) == total else "未完成")
                albums.append({"id": summary.album_id, "album_id": summary.album_id,
                               "title": summary.title, "total": total, "status": status,
                               "percent": round(counts.get("done", 0) * 100 / total) if total else 0,
                               "failed": counts.get("failed", 0), "queued": queued})
            payload = {"snapshot": snap, "events": batch["events"],
                       "next": batch["next"], "albums": albums}
            for key in ("gate", "host_health", "deferred"):
                if key in snap:
                    payload[key] = snap[key]
            self.send_data(200, payload)

        def album_detail(self, ident, params):
            header = album_header(ident)
            if header is None:
                self.send_data(404, {"error": "相册不存在"})
                return
            title, url = header
            query = _album_query(params)
            reason = query["reason"] if query["filter_by"] == "failed" else None
            records = None
            if reason:
                # 错误原因是展示层中文，数据库存的是原文：先取出失败文件再按原因过滤。
                all_records = store.list_files(ident)
                records = all_records
                matched = [record for record in all_records
                           if record.status == "failed" and _file_error(record.last_error) == reason]
                result = _fallback_query(matched, query["filter_by"], query["search"],
                                         query["sort_by"], query["sort_dir"],
                                         query["page"], query["page_size"])
                counts = {status: sum(r.status == status for r in all_records) for status in STATUSES}
                total = len(all_records)
            elif hasattr(store, "query_files") and hasattr(store, "album_counts"):
                result = store.query_files(ident, filter_by=query["filter_by"], search=query["search"],
                                           sort_by=query["sort_by"], sort_dir=query["sort_dir"],
                                           page=query["page"], page_size=query["page_size"])
                counts = store.album_counts(ident)
                total = sum(counts.values())
            else:
                records = store.list_files(ident)
                result = _fallback_query(records, query["filter_by"], query["search"],
                                         query["sort_by"], query["sort_dir"],
                                         query["page"], query["page_size"])
                counts = {status: sum(r.status == status for r in records) for status in STATUSES}
                total = len(records)
            kind_counts = _album_kind_counts(store, ident, records)
            error_summary = _album_error_summary(store, ident, records)
            queued = queued_ids(ident)
            active = {item["file_id"]: item for item in coordinator.snapshot().get("active") or []
                      if item.get("album_id") == ident}
            names = None
            files = []
            for record in result["items"]:
                item = asdict(record)
                valid = _link_valid(record)
                if valid and names is None:
                    # 只有当前页确有“链接已生成”的记录才取整册文件名，
                    # 普通翻页不必全量读取数千条文件；结果按数据版本缓存复用。
                    names = export_names(ident)
                item.update(download_url=export.download_url(record, config, names) if valid else None,
                            last_error=_file_error(record.last_error),
                            queued=record.file_id in queued,
                            active=record.file_id in active,
                            progress=active.get(record.file_id))
                item.pop("link_url", None)
                files.append(item)
            self.send_data(200, {"album_id": ident, "title": title, "url": url,
                                 "files": files, "counts": counts, "kind_counts": kind_counts,
                                 "error_summary": error_summary, "total": total,
                                 "total_filtered": result["total_filtered"],
                                 "page": result["page"], "page_size": result["page_size"],
                                 "pages": result["pages"],
                                 "percent": round(counts.get("done", 0) * 100 / total) if total else 0,
                                 "folder": store.get_meta(f"web:{ident}:folder") or ""})

        def drain_body(self, length):
            """Discard only a small leading slice, bounded in time and bytes."""
            deadline = time.monotonic() + _DRAIN_GRACE
            remaining = min(length, _DRAIN_LIMIT)
            while remaining > 0:
                budget = deadline - time.monotonic()
                if budget <= 0:
                    return
                try:
                    self.connection.settimeout(budget)
                    chunk = self.rfile.read(min(remaining, 65536))
                except OSError:
                    return
                if not chunk:
                    return
                remaining -= len(chunk)

        def read_body(self, length):
            """Read the whole (size-checked) request body into memory."""
            chunks, remaining = [], length
            while remaining:
                chunk = self.rfile.read(min(remaining, 65536))
                if not chunk:
                    self.close_connection = True
                    raise ValueError("请求正文长度无效")
                chunks.append(chunk)
                remaining -= len(chunk)
            return chunks

        def do_POST(self):
            server.touch_activity()
            try:
                if self.headers.get("Transfer-Encoding"):
                    self.close_connection = True
                    raise ValueError("不支持分块请求正文")
                lengths = self.headers.get_all("Content-Length", [])
                if len(lengths) != 1 or not re.fullmatch(r"[0-9]+", lengths[0]):
                    # 正文长度不明时无法安全复用连接。
                    self.close_connection = True
                    raise ValueError("请求正文长度无效")
                length = int(lengths[0])
                if length > _BODY_LIMIT:
                    # 先回 413 并声明关闭，再限时限量丢弃开头，不等整个正文。
                    self.close_connection = True
                    self.send_data(413, {"error": "请求正文过大"})
                    self.drain_body(length)
                    return
                chunks = self.read_body(length)
                if self.headers.get_content_type() != "application/json":
                    self.send_data(415, {"error": "请求须使用 application/json"})
                    return
                body = json.loads(b"".join(chunks))
                if not isinstance(body, dict):
                    raise ValueError("JSON 正文须为对象")
                self.dispatch(body)
            except Exception as exc:
                self.fail(exc)

        def send_rate_limited(self, seconds):
            self.send_data(429, {"error": "被网站限速，已暂停派发新文件；建议等待 "
                                          f"{seconds} 秒后再添加相册", "retry_after": seconds})

        def fetch_album(self, fetch):
            """Run one album fetch and apply the shared pause/cooldown rules.

            Returns (result, error, seconds): success has error None; a challenge
            or rate limit updates scheduler state first and returns the caught
            exception, with seconds set only for rate limits.
            """
            try:
                return fetch(), None, None
            except ChallengeRequired as exc:
                # Parsing happens off the work queue; still pause everything
                # through the scheduler so the UI shows the challenge reason.
                coordinator.pause_for_challenge()
                return None, exc, None
            except RateLimited as exc:
                coordinator.register_rate_limit(getattr(exc, "retry_after", None))
                seconds = max(1, math.ceil(coordinator.cooldown_remaining()))
                return None, exc, seconds

        def add_album_route(self, body):
            value = body.get("url")
            if not isinstance(value, str) or not value.strip():
                raise ValueError("请输入相册链接")
            result, error, seconds = self.fetch_album(lambda: add_one(value.strip()))
            if error is not None:
                if seconds is not None:
                    self.send_rate_limited(seconds)
                    return
                raise error
            # 单个添加保持原有响应字段；批量添加另外给出数量摘要。
            self.send_data(200, {"album_id": result["album_id"], "title": result["title"]})

        def batch_add_route(self, body):
            urls = body.get("urls")
            if not isinstance(urls, list):
                raise ValueError("urls 须为相册链接数组")
            cleaned = []
            for value in urls:
                if not isinstance(value, str):
                    raise ValueError("urls 须为相册链接数组")
                if value.strip():
                    cleaned.append(value.strip())
            if not 1 <= len(cleaned) <= 100:
                raise ValueError("一次请添加 1 至 100 个链接")
            added, errors, stopped = [], [], None
            for value in cleaned:
                try:
                    result, error, seconds = self.fetch_album(lambda: add_one(value))
                except _CoolingDown as exc:
                    stopped = f"{exc}，已停止继续添加"
                    break
                except Exception as exc:
                    errors.append({"url": value, "error": _error_text(exc)})
                    continue
                if error is not None:
                    if seconds is not None:
                        stopped = (f"被网站限速，已暂停派发新文件；建议等待 {seconds} 秒后重试，"
                                   "已停止继续添加")
                    else:
                        stopped = "网站要求人机验证，已暂停并停止继续添加"
                    break
                added.append(result)
            self.send_data(200, {"added": added, "errors": errors, "stopped_reason": stopped})

        def refresh_route(self, ident, url):
            remaining = coordinator.cooldown_remaining()
            if remaining:
                raise _CoolingDown(max(1, math.ceil(remaining)))

            def resolve():
                # Network parsing runs outside the scheduler lock.
                client = coordinator.new_client()
                try:
                    return client.get_album(url)
                finally:
                    client.session.close()

            fresh, error, seconds = self.fetch_album(resolve)
            if error is not None:
                if seconds is not None:
                    self.send_rate_limited(seconds)
                    return
                raise error
            fresh = Album(ident, fresh.title, fresh.url or url, fresh.files)

            def persist():
                coordinator.ensure_album_idle(ident)
                if hasattr(store, "upsert_album_diff"):
                    diff = store.upsert_album_diff(fresh)
                else:
                    before = {record.file_id for record in store.list_files(ident)}
                    store.upsert_album(fresh)
                    current = {file.file_id for file in fresh.files}
                    diff = {"total": len(fresh.files),
                            "added": len(current - before), "existing": len(current & before)}
                return {"album_id": ident, "title": fresh.title, "total": diff["total"],
                        "added": diff["added"], "existing": diff["existing"]}
            result = coordinator.mutate(persist)
            # 失效放在 mutate 返回之后，避免并发详情请求从调度器尚未
            # 清空的 _names_by_album 写回过期文件名。
            invalidate_export_names(ident)
            self.send_data(200, result)

        def save_settings_route(self, body):
            # 前端提 {settings: {...}}，旧调用方直接提扁平 dict，两种都接受。
            payload = body.get("settings", body)
            if not isinstance(payload, dict):
                raise ValueError("settings 须为对象")
            _validate_overrides(payload)

            def save():
                path = config_path()
                saved = load_config(path)
                values = {key: getattr(saved, key) for key in EDITABLE_CONFIG_KEYS}
                values.update(payload)
                _validate_overrides(values)
                apply = getattr(coordinator, "apply_runtime_config", None)
                lanes = coordinator.snapshot()["lanes"]
                previous, concurrency = {}, {}
                for lane in ("image", "video"):
                    key = f"{lane}_concurrency"
                    previous[key] = lanes[lane]["setting"]
                    # 只有用户提交了该通道才改它；未提交的通道以运行态为准（
                    # 顶栏快捷选择），不能因配置文件里的旧值被改回去。
                    if key in payload:
                        concurrency[lane] = values[key]
                # 先持久化：写 TOML 失败时运行期配置完全不变，无需回滚。
                save_config_overrides(payload, path)
                effective = values | previous
                # 保留未提交的通道在队列页面单独设置的并发数。
                effective.update({f"{lane}_concurrency": value
                                  for lane, value in concurrency.items()})
                if callable(apply):
                    apply(replace(config, **effective))
                else:
                    for lane, value in concurrency.items():
                        coordinator.set_concurrency(lane, value)
                # 用 effective 而不是旧 values，避免把未提交的顶栏并发改回旧值。
                for key, value in effective.items():
                    setattr(config, key, value)
                return {"settings": settings_payload(), "message": "已保存设置"}

            # 持有调度器的写锁，串行更新配置文件和运行态。
            self.send_data(200, coordinator.mutate(save))

        def clear_hosts_route(self, body):
            host = body.get("host")
            if host is not None and not isinstance(host, str):
                raise ValueError("host 须为字符串或不传")
            if isinstance(host, str):
                host = host.strip() or None
            clearer = getattr(coordinator, "clear_host_health", None)
            if callable(clearer):
                result = clearer(host)
                health = result if isinstance(result, list) else host_health_snapshot()
            else:
                from .downloader import clear_host_health
                clear_host_health(host)
                health = host_health_snapshot()
            self.send_data(200, {"ok": True, "host_health": health})

        def cancel_queue_route(self, body):
            cancel_all = body.get("all", False)
            album_id = body.get("album_id")
            if not isinstance(cancel_all, bool) or (cancel_all and album_id is not None):
                raise ValueError("all 须为布尔值，且不能同时指定 album_id")
            if album_id is not None and (not isinstance(album_id, str) or not album_id.strip()):
                raise ValueError("album_id 须为非空字符串")
            if not cancel_all and album_id is None:
                raise ValueError("请指定 all 或 album_id")
            if album_id is not None:
                album_id = album_id.strip()
            canceller = getattr(coordinator, "cancel_all_queued", None)
            if callable(canceller):
                # 在调度器锁内重新筛选，避免先取列表再取消时撞上刚开始的文件。
                cancelled = canceller(None if cancel_all else album_id)
            else:
                work = queued_work()
                if album_id is not None:
                    work = [item for item in work if item.album_id == album_id]
                groups = {}
                for item in work:
                    groups.setdefault(item.album_id, []).append(item.file_id)
                cancelled = 0
                for ident, ids in groups.items():
                    cancelled += coordinator.cancel_queued(ident, ids)
            message = (f"已取消 {cancelled} 个排队中的文件" if cancelled
                       else "当前没有排队中的文件")
            self.send_data(200, {"cancelled": cancelled, "message": message})

        def dismiss_pause_route(self):
            dismiss = getattr(coordinator, "dismiss_auto_pause", None)
            if callable(dismiss):
                state = dismiss()
                if not isinstance(state, dict):
                    state = coordinator.snapshot()
            else:
                snap = coordinator.snapshot()
                # 旧调度器没有清除自动暂停的接口：只在没有排队项时恢复。
                if snap.get("paused") and snap.get("queued", 0) == 0:
                    state = coordinator.resume_all()
                else:
                    state = snap
            if not isinstance(state, dict):
                state = coordinator.snapshot()
            self.send_data(200, {"state": state})

        def shutdown_route(self):
            # 关闭时不再保留本次连接，响应头直接声明 close。
            self.close_connection = True
            self.send_data(200, {"message": "正在暂停并关闭本地服务"})

            def stop():
                time.sleep(_SHUTDOWN_DELAY)
                server.idle_stop.set()
                try:
                    coordinator.pause_all()
                except Exception:
                    pass
                # 先让长连接读到 EOF，否则关闭时要逐个等它们 30 秒超时。
                server.close_connections()
                try:
                    server.shutdown()
                except Exception:
                    pass
            threading.Thread(target=stop, daemon=True).start()

        def delete_files_route(self, body, ident):
            scope = {}
            if "select_matching" in body or "file_ids" in body:
                ids = resolve_target_ids(body, ident, allow_empty=True)
                if "select_matching" in body:
                    blocked = busy_ids(ident)
                    ids = [i for i in ids if i not in blocked]
                    if not ids:
                        return 0, "当前筛选下没有可操作的文件；磁盘上已下载的文件未删除"
                scope["file_ids"] = ids
            if "statuses" in body:
                statuses = body["statuses"]
                if (not isinstance(statuses, list) or not statuses
                        or any(not isinstance(s, str) or s not in STATUSES for s in statuses)):
                    raise ValueError("statuses 须为非空状态数组")
                scope["statuses"] = list(dict.fromkeys(statuses))
            if not scope:
                raise ValueError("请指定要清除的文件 id 或状态")
            deleted = coordinator.purge_files(ident, **scope)
            invalidate_export_names(ident)
            return deleted, f"已清除 {deleted} 条文件记录；磁盘上已下载的文件未删除"

        def dispatch(self, body):
            path = unquote(urlsplit(self.path).path)
            if path == "/api/albums":
                self.add_album_route(body)
                return
            if path == "/api/albums/batch":
                self.batch_add_route(body)
                return
            if path == "/api/settings":
                self.save_settings_route(body)
                return
            if path == "/api/hosts/clear":
                self.clear_hosts_route(body)
                return
            if path == "/api/queue/cancel":
                self.cancel_queue_route(body)
                return
            if path == "/api/queue/dismiss-pause":
                self.dismiss_pause_route()
                return
            if path == "/api/server/shutdown":
                self.shutdown_route()
                return
            if path == "/api/pick-folder":
                initial = body.get("initial")
                if initial is not None and not isinstance(initial, str):
                    raise ValueError("初始路径须为字符串")
                self.send_data(200, {"path": flows.pick_folder(initial)})
                return
            if path in ("/api/queue/pause", "/api/queue/resume"):
                self.send_data(200, coordinator.pause_all() if path.endswith("pause") else coordinator.resume_all())
                return
            if path == "/api/queue/concurrency":
                lane, value = body.get("lane"), body.get("value")
                if lane not in ("image", "video") or type(value) is not int or not 1 <= value <= (6 if lane == "image" else 3):
                    raise ValueError("图片同时下载数须为 1–6，视频须为 1–3")
                self.send_data(200, coordinator.set_concurrency(lane, value))
                return
            # ---- 清除记录：只删除状态库里的记录，磁盘上已下载的文件一律不动 ----
            match = re.fullmatch(r"/api/albums/([A-Za-z0-9_-]+)/(purge|files/delete|refresh)", path)
            if match:
                ident, op = match.groups()
                meta = store.get_album_meta(ident)
                if meta is None:
                    self.send_data(404, {"error": "相册不存在"})
                    return
                if op == "refresh":
                    self.refresh_route(ident, meta["url"])
                    return
                if op == "purge":
                    deleted = coordinator.purge_album(ident)
                    invalidate_export_names(ident)
                    message = f"已清除 {deleted} 条文件记录；磁盘上已下载的文件未删除"
                else:
                    deleted, message = self.delete_files_route(body, ident)
                self.send_data(200, {"deleted": deleted, "message": message})
                return
            match = re.fullmatch(r"/api/albums/([A-Za-z0-9_-]+)/([a-z-]+)", path)
            if not match:
                self.send_data(404, {"error": "地址不存在"})
                return
            ident, op = match.groups()
            album = store.get_album(ident) if op == "open-folder" else store.get_album_meta(ident)
            if album is None:
                self.send_data(404, {"error": "相册不存在"})
                return
            if op == "enqueue":
                if body.get("action") not in ("download", "link"):
                    raise ValueError("action 须为 download 或 link")
                ids = resolve_target_ids(body, ident)
                self.send_data(200, coordinator.enqueue(ident, ids, body["action"]))
            elif op == "cancel-queue":
                ids = resolve_target_ids(body, ident, allow_empty=True)
                if "select_matching" in body:
                    queued = queued_ids(ident)
                    ids = [i for i in ids if i in queued]
                    if not ids:
                        self.send_data(200, {"cancelled": 0, "message": "当前筛选下没有排队中的文件"})
                        return
                cancelled = coordinator.cancel_queued(ident, ids)
                self.send_data(200, {"cancelled": cancelled,
                                     "message": f"已取消 {cancelled} 个排队中的文件"})
            elif op == "retry-failed":
                self.send_data(200, coordinator.retry_failed(ident))
            elif op == "remove":
                def remove():
                    cancelled = coordinator.cancel_album(ident)
                    store.set_album_hidden(ident, True)
                    return cancelled
                cancelled = coordinator.mutate(remove)
                prune_failures(ident, [record.file_id for record in store.list_files(ident)])
                self.send_data(200, {"cancelled": cancelled, "message": "已从列表移除，保留文件与记录"})
            elif op == "open-folder":
                # 只在调度锁内解析/绑定目标目录，打开系统资源管理器放在锁外。
                dest = coordinator.mutate(lambda: flows.album_dest(config, album, store=store))
                flows.open_folder(dest)
                self.send_data(200, {"message": "已打开下载文件夹"})
            elif op == "check":
                folder = body.get("folder")
                if not isinstance(folder, str) or not folder.strip():
                    raise ValueError("请选择或输入外部下载文件夹")
                folder = folder.strip()

                def check():
                    result = flows.check_folder(store, ident, folder, checks=cache)
                    store.set_meta(f"web:{ident}:folder", folder)
                    data = asdict(result)
                    data["failed_ids"] = list(dict.fromkeys(result.missing + result.mismatched))
                    return data
                keys = [(ident, record.file_id) for record in store.list_files(ident)]
                # Directory listing and content checks run outside the lock;
                # inside it only renames and record writes remain.
                coordinator.ensure_files_idle(keys)
                cache = flows.prescan_folder(store, ident, folder)
                self.send_data(200, coordinator.mutate(check, file_keys=keys))
            elif op == "handback":
                ids = mutable_ids(body, ident)
                updated = coordinator.mutate(lambda: flows.hand_back(store, ident, ids),
                                             file_keys=[(ident, i) for i in ids])
                prune_failures(ident, ids)
                self.send_data(200, {"updated": updated})
            elif op in ("skip", "mark-done"):
                ids = mutable_ids(body, ident, require_path=op == "mark-done")

                def change():
                    if op == "mark-done":
                        from .confirm import mark_done
                        return mark_done(store, ident, ids, body.get("paths"))
                    store.update_files([(ident, i, {"status": "skipped", "last_error": None}) for i in ids])
                    return len(ids)
                updated = coordinator.mutate(change, file_keys=[(ident, i) for i in ids])
                prune_failures(ident, ids)
                self.send_data(200, {"updated": updated})
            else:
                self.send_data(404, {"error": "地址不存在"})

    class Server(ThreadingHTTPServer):
        # 空闲的长连接不能卡住退出：处理线程设为 daemon，关闭时只做限时收尾。
        daemon_threads = True
        block_on_close = True

        def __init__(self, *args, **kwargs):
            self._close_lock = threading.Lock()
            self._closed = False
            # 活动连接的登记表，关闭服务时用来主动断开空闲长连接。
            self.connections = set()
            self._conn_lock = threading.Lock()
            # 在途请求计数与等待条件：关闭时先等在途请求归零，再关调度器和库。
            self._idle = threading.Condition()
            self._inflight = 0
            # 处理并发上限，防止大量连接把处理线程和内存吃满。
            self.slots = threading.BoundedSemaphore(_MAX_CONNECTIONS)
            # 保活 SSE 连接单独限流，不与普通 API 请求争用槽位。
            self.sse_slots = threading.BoundedSemaphore(_MAX_SSE_CONNECTIONS)
            # 网页保活与空闲自动退出状态。
            self._activity_lock = threading.Lock()
            self._active_clients = 0
            self._seen_client = False
            now = time.monotonic()
            self._started_at = now
            self._last_empty_at = now
            self.keepalive_ping = _KEEPALIVE_PING
            self.idle_stop = threading.Event()
            super().__init__(*args, **kwargs)

        def client_connected(self):
            with self._activity_lock:
                self._active_clients += 1
                self._seen_client = True

        def add_connection(self, connection):
            with self._conn_lock:
                self.connections.add(connection)

        def discard_connection(self, connection):
            with self._conn_lock:
                self.connections.discard(connection)

        def connection_snapshot(self):
            with self._conn_lock:
                return list(self.connections)

        def close_connections(self):
            """Shut every tracked connection down; used by both exit paths."""
            for connection in self.connection_snapshot():
                try:
                    connection.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

        def client_disconnected(self):
            with self._activity_lock:
                if self._active_clients > 0:
                    self._active_clients -= 1
                if self._active_clients == 0:
                    self._last_empty_at = time.monotonic()

        def touch_activity(self):
            with self._activity_lock:
                self._last_empty_at = time.monotonic()

        def has_active_work(self):
            snap = coordinator.snapshot()
            if snap.get("active"):
                return True
            if not snap.get("paused") and snap.get("queued", 0) > 0:
                return True
            return False

        def should_idle_shutdown(self, *, idle_timeout, startup_grace, now=None):
            if idle_timeout <= 0:
                return False
            current = time.monotonic() if now is None else float(now)
            with self._activity_lock:
                if self._active_clients > 0:
                    return False
                # 有请求正在处理时不能退出；在途计数在调度器锁之外读取。
                with self._idle:
                    if self._inflight > 0:
                        return False
                seen = self._seen_client
                idle_since = self._last_empty_at
            # has_active_work 会取调度器锁，必须在活动锁之外调用。
            if self.has_active_work():
                with self._activity_lock:
                    self._last_empty_at = current
                return False
            if not seen:
                return (current - self._started_at) >= max(idle_timeout, startup_grace)
            return (current - idle_since) >= idle_timeout

        def start_idle_watchdog(self, *, idle_timeout, startup_grace=60.0, poll_interval=1.0):
            if idle_timeout <= 0:
                return None
            interval = max(0.05, min(float(poll_interval), idle_timeout / 4.0 if idle_timeout > 0 else 1.0))

            def watch():
                while not self.idle_stop.wait(interval):
                    if self.should_idle_shutdown(idle_timeout=idle_timeout, startup_grace=startup_grace):
                        self.idle_stop.set()
                        try:
                            coordinator.pause_all()
                        except Exception:
                            pass
                        self.close_connections()
                        try:
                            self.shutdown()
                        except Exception:
                            pass
                        return

            thread = threading.Thread(target=watch, name="bunkrdl-idle-watchdog", daemon=True)
            thread.start()
            return thread

        def acquire_slot(self):
            return self.slots.acquire(timeout=_SLOT_WAIT)

        def acquire_sse_slot(self):
            return self.sse_slots.acquire(timeout=_SLOT_WAIT)

        def enter(self):
            with self._idle:
                self._inflight += 1

        def leave(self):
            with self._idle:
                self._inflight -= 1
                if self._inflight <= 0:
                    self._idle.notify_all()

        def wait_inflight(self, timeout):
            """Wait (bounded) until no request handler is still running."""
            deadline = time.monotonic() + timeout
            with self._idle:
                while self._inflight > 0:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return False
                    self._idle.wait(remaining)
                return True

        def handle_error(self, request, client_address):
            # 关闭服务时会主动断开长连接，这类读取错误不必打扰用户。
            pass

        def server_close(self):
            with self._close_lock:
                if self._closed:
                    return
                self._closed = True
                self.idle_stop.set()
                # 先关监听套接字，再断开空闲长连接，最后限时等在途请求收尾；
                # daemon 处理线程不会被无限等待。
                socketserver.TCPServer.server_close(self)
                self.close_connections()
                self.wait_inflight(_CLOSE_GRACE)
                coordinator.close()
                if owned:
                    store.close()

    server = None
    try:
        server = Server(("127.0.0.1", port), Handler)
        server.coordinator = coordinator
        server.store = store
        coordinator.start()
        return server
    except BaseException:
        if server is not None:
            server.server_close()
        else:
            coordinator.close()
            if owned:
                store.close()
        raise


def serve(config, store=None, host=None, port=None, *, open_browser=False, opener=None):
    server = make_server(config, store, host, port)
    url = f"http://127.0.0.1:{server.server_port}/"
    print(f"本地页面：{url}", flush=True)
    if open_browser:
        try:
            (opener or webbrowser.open)(url)
        except Exception:
            # 浏览器打不开不影响服务；用户仍可手动访问打印出的地址。
            pass
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("已停止，可再次运行继续", flush=True)
    finally:
        server.server_close()
