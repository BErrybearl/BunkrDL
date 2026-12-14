"""浏览器 WebUI 启动器：本机服务常驻，界面交给系统默认浏览器。"""
from __future__ import annotations

import errno
import http.client
import json
import os
import sys
import threading
import time
import webbrowser
from pathlib import Path

from .guard import JobLock
from .models import JobBusy

TITLE = 'Bunkr 下载'
DEFAULT_URL = 'http://127.0.0.1:8766/'
# 服务绑定后稍等片刻再打开浏览器，避免页面抢先请求还没就绪。
OPEN_DELAY = .15
DEFAULT_IDLE_TIMEOUT = 20.0
STARTUP_IDLE_GRACE = 60.0
# 单实例锁冲突时，另一个进程可能刚拿到锁、还没写完端点文件。
ENDPOINT_RETRIES = 10
ENDPOINT_RETRY_DELAY = 0.2


def _is_bunkrdl_service(port):
    """GET /api/settings：端口上确实是本机 BunkrDL 服务而非其他进程。"""
    connection = http.client.HTTPConnection('127.0.0.1', port, timeout=1)
    try:
        connection.request('GET', '/api/settings',
                           headers={'Host': f'127.0.0.1:{port}'})
        response = connection.getresponse()
        if response.status != 200:
            return False
        data = json.loads(response.read(65536).decode('utf-8'))
        return (isinstance(data, dict) and isinstance(data.get('state_db'), str)
                and isinstance(data.get('config_path'), str))
    except (OSError, ValueError, TypeError, http.client.HTTPException):
        return False
    finally:
        connection.close()


def default_idle_timeout():
    raw = os.environ.get('BUNKRDL_IDLE_TIMEOUT', '').strip()
    if raw:
        try:
            value = float(raw)
            if value >= 0:
                return value
        except ValueError:
            pass
    return DEFAULT_IDLE_TIMEOUT


def notify(message):
    """Also works under pythonw, where stderr is None."""
    if sys.stderr is not None:
        print(message, file=sys.stderr)
    if os.name == 'nt':
        import ctypes
        ctypes.windll.user32.MessageBoxW(None, message, TITLE, 0x10)


def startup_message(error):
    if isinstance(error, JobBusy):
        return '命令行或其他网页任务正在运行，请先暂停或结束该任务，再重新打开下载页面。'
    return f'无法打开下载页面，请检查状态库路径、访问权限和配置。原因：{error}'


def startup_check(config):
    # Do not recover or mutate state until we know the task lock is available.
    from .store import Store
    with JobLock(config.state_db):
        store = Store(config.state_db)
        store.close()


def bind_server(config, factory=None):
    """Bind rather than probe: no check/bind race and no unrelated errors hidden."""
    if factory is None:
        from .web import make_server
        factory = make_server
    port = config.web_port
    if isinstance(port, bool) or not isinstance(port, int) or not 1 <= port <= 65535:
        raise ValueError('网页端口须为 1 至 65535 的整数')
    while port <= 65535:
        try:
            return factory(config, host='127.0.0.1', port=port)
        except OSError as error:
            if error.errno != errno.EADDRINUSE and getattr(error, 'winerror', None) != 10048:
                raise
            port += 1
    raise OSError('没有可用的本机端口')


def _browser_open(opener, url):
    # 定时器线程里的异常不该影响服务进程。
    try:
        opener(url)
    except Exception:
        pass


class AppInstance:
    """单实例锁 + 端点文件；与任务锁分开，同一状态库只跑一个 WebUI。"""
    def __init__(self, db_path):
        # JobLock 会补上 .lock，因此得到 <state_db>.webui.lock。
        self.lock = JobLock(str(Path(db_path).expanduser().resolve()) + '.webui')
        self.endpoint = Path(str(self.lock.path) + '.json')

    def acquire(self):
        self.lock.__enter__()

    def write_endpoint(self, port):
        self.endpoint.parent.mkdir(parents=True, exist_ok=True)
        self.endpoint.write_text(
            json.dumps({'port': port, 'url': f'http://127.0.0.1:{port}/'}),
            encoding='utf-8')

    def existing_url(self):
        """已有实例在跑就返回它的地址；端点缺失、过期或不是本服务返回 None。"""
        try:
            data = json.loads(self.endpoint.read_text(encoding='utf-8'))
            port = data['port']
            if isinstance(port, bool) or not isinstance(port, int) or not 1 <= port <= 65535:
                return None
            url = data.get('url') or f'http://127.0.0.1:{port}/'
            if not _is_bunkrdl_service(port):
                return None
            return url
        except (OSError, ValueError, KeyError, TypeError):
            return None

    def wait_existing_url(self, *, retries=ENDPOINT_RETRIES, delay=ENDPOINT_RETRY_DELAY):
        """短暂重试：竞争进程可能刚拿到锁，端点文件还没写入。"""
        for attempt in range(max(1, retries)):
            url = self.existing_url()
            if url:
                return url
            if attempt + 1 < retries:
                time.sleep(delay)
        return None

    def close(self):
        if self.lock.handle is None:
            return
        try:
            self.endpoint.unlink(missing_ok=True)
        finally:
            self.lock.__exit__(None, None, None)


def run(config, *, open_browser=True, opener=None, factory=None):
    """启动后台 Web 服务并打开浏览器；服务退出后清理实例锁和端点文件。"""
    if opener is None:
        opener = webbrowser.open
    instance = AppInstance(config.state_db)
    try:
        instance.acquire()
    except JobBusy:
        url = instance.wait_existing_url()
        if url:
            opener(url)
        else:
            notify('Bunkr 下载已经在运行，但暂时无法读取页面地址，请稍后再试或直接访问 '
                   + DEFAULT_URL)
        return 0
    except OSError as error:
        notify(startup_message(error))
        return 1
    server = None
    timer = None
    try:
        try:
            startup_check(config)
            server = bind_server(config, factory=factory)
        except Exception as error:
            notify(startup_message(error))
            return 1
        url = f'http://127.0.0.1:{server.server_port}/'
        instance.write_endpoint(server.server_port)
        idle_timeout = default_idle_timeout()
        if idle_timeout > 0 and hasattr(server, 'start_idle_watchdog'):
            server.start_idle_watchdog(idle_timeout=idle_timeout, startup_grace=STARTUP_IDLE_GRACE)
        if open_browser:
            timer = threading.Timer(OPEN_DELAY, _browser_open, args=(opener, url))
            timer.daemon = True
            timer.start()
        try:
            # 主线程阻塞；网页端请求关闭、空闲自动退出或 Ctrl+C 都会让 serve_forever 结束。
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        return 0
    finally:
        if timer is not None:
            timer.cancel()
        if server is not None:
            try:
                server.server_close()
            except Exception:
                pass
        instance.close()
