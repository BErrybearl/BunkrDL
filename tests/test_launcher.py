"""WebUI 启动器离线契约。不打开真实浏览器，也不启动任何桌面窗口。"""
import os
import tempfile

os.environ['BUNKRDL_HOME'] = os.path.join(tempfile.gettempdir(), f'bunkrdl-tests-{os.getpid()}')

import contextlib
import errno
import json
import socket
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import Mock, patch

from bunkrdl import launcher
from bunkrdl.config import Config
from bunkrdl.guard import JobLock
from bunkrdl.models import JobBusy


class FakeServer:
    """替身服务：serve_forever 阻塞到 shutdown 被调用。"""
    def __init__(self, port=8765):
        self.server_port = port
        self.stopped = threading.Event()
        self.shutdown_called = False
        self.close_count = 0

    def serve_forever(self):
        self.stopped.wait(5)

    def shutdown(self):
        self.shutdown_called = True
        self.stopped.set()

    def server_close(self):
        self.close_count += 1


@contextlib.contextmanager
def settings_service(payload=None):
    """A local HTTP service with the real settings shape (or a wrong one)."""
    body = json.dumps(payload if payload is not None else {
        'state_db': 'db', 'config_path': 'config.toml'}).encode('utf-8')

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != '/api/settings':
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header('Content-Type', 'application/json; charset=utf-8')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    service = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=service.serve_forever, daemon=True)
    thread.start()
    try:
        yield service
    finally:
        service.shutdown()
        service.server_close()
        thread.join(2)


class Contracts(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.config = Config(state_db=str(Path(self.temp.name) / 'state.db'))

    def test_startup_task_lock(self):
        with JobLock(self.config.state_db):
            with self.assertRaises(JobBusy) as caught:
                launcher.startup_check(self.config)
        self.assertIn('命令行', launcher.startup_message(caught.exception))
        self.assertFalse(Path(self.config.state_db).exists())

    def test_startup_database_error(self):
        self.config.state_db = self.temp.name  # a directory cannot be opened as SQLite
        with self.assertRaises(Exception) as caught:
            launcher.startup_check(self.config)
        self.assertIn('状态库路径', launcher.startup_message(caught.exception))

    def test_startup_ok_releases_task_lock(self):
        launcher.startup_check(self.config)
        with JobLock(self.config.state_db):
            pass

    def test_instance_conflict_and_release(self):
        first, second = (launcher.AppInstance(self.config.state_db) for _ in range(2))
        first.acquire()
        try:
            with self.assertRaises(JobBusy):
                second.acquire()
            # WebUI lock never claims the download task lock.
            with JobLock(self.config.state_db):
                pass
        finally:
            first.close()
        second.acquire()
        second.close()

    def test_instance_endpoint_url_and_stale_detection(self):
        instance = launcher.AppInstance(self.config.state_db)
        instance.acquire()
        self.addCleanup(instance.close)
        self.assertIsNone(instance.existing_url())
        with settings_service() as service:
            port = service.server_port
            instance.write_endpoint(port)
            self.assertEqual(instance.existing_url(), f'http://127.0.0.1:{port}/')
        # Service closed: the recorded endpoint is stale.
        self.assertIsNone(instance.existing_url())

    def test_instance_endpoint_rejects_non_bunkrdl_service(self):
        instance = launcher.AppInstance(self.config.state_db)
        instance.acquire()
        self.addCleanup(instance.close)
        with settings_service({'hello': 'world'}) as service:
            instance.write_endpoint(service.server_port)
            self.assertIsNone(instance.existing_url())

    def test_existing_url_short_retry_waits_for_endpoint_write(self):
        instance = launcher.AppInstance(self.config.state_db)
        with patch.object(instance, 'existing_url',
                          side_effect=[None, None, 'http://127.0.0.1:9999/']) as probe, \
                patch.object(launcher.time, 'sleep') as sleep:
            self.assertEqual(instance.wait_existing_url(retries=3, delay=0.2),
                             'http://127.0.0.1:9999/')
        self.assertEqual(probe.call_count, 3)
        self.assertEqual(sleep.call_count, 2)

    def test_instance_close_removes_endpoint_and_lock(self):
        instance = launcher.AppInstance(self.config.state_db)
        instance.acquire()
        instance.write_endpoint(18765)
        self.assertTrue(instance.endpoint.exists())
        instance.close()
        self.assertFalse(instance.endpoint.exists())
        with launcher.AppInstance(self.config.state_db).lock:
            pass

    def test_occupied_port_selects_next_real_port(self):
        # Keep the original socket bound throughout, so this checks actual binding.
        with socket.socket() as occupied:
            occupied.bind(('127.0.0.1', 0))
            occupied.listen()
            start = occupied.getsockname()[1]
            self.config.web_port = start
            selected = []

            def bind(config, host, port):
                sock = socket.socket()
                try:
                    sock.bind((host, port))
                except OSError:
                    sock.close()
                    raise
                selected.append(sock)
                return type('Server', (), {'server_port': port})()
            try:
                server = launcher.bind_server(self.config, bind)
                self.assertGreaterEqual(server.server_port, start + 1)
            finally:
                for sock in selected:
                    sock.close()

    def test_unrelated_bind_error_is_not_retried(self):
        factory = Mock(side_effect=PermissionError(errno.EACCES, 'denied'))
        with self.assertRaises(PermissionError):
            launcher.bind_server(self.config, factory)
        factory.assert_called_once()

    def test_port_exhaustion(self):
        self.config.web_port = 65535
        with self.assertRaisesRegex(OSError, '没有可用'):
            launcher.bind_server(self.config, Mock(side_effect=OSError(errno.EADDRINUSE, 'busy')))

    def test_invalid_port(self):
        for port in (0, -1, True, '8765', 65536):
            self.config.web_port = port
            with self.assertRaises(ValueError):
                launcher.bind_server(self.config, Mock())

    def test_run_writes_endpoint_opens_browser_and_cleans_up(self):
        server = FakeServer(port=18765)
        opened = []

        def opener(url):
            opened.append(url)
            server.shutdown()

        self.assertEqual(launcher.run(self.config, opener=opener,
                                      factory=lambda *args, **kwargs: server), 0)
        self.assertEqual(opened, ['http://127.0.0.1:18765/'])
        self.assertTrue(server.shutdown_called)
        self.assertEqual(server.close_count, 1)
        endpoint = launcher.AppInstance(self.config.state_db).endpoint
        self.assertFalse(endpoint.exists())
        with launcher.AppInstance(self.config.state_db).lock:
            pass

    def test_run_without_browser_does_not_open_it(self):
        server = FakeServer(port=18766)
        opener = Mock()
        threading.Timer(.1, server.shutdown).start()
        self.assertEqual(launcher.run(self.config, open_browser=False, opener=opener,
                                      factory=lambda *args, **kwargs: server), 0)
        opener.assert_not_called()
        self.assertEqual(server.close_count, 1)

    def test_keyboard_interrupt_cleans_up(self):
        class Interrupted(FakeServer):
            def serve_forever(self):
                raise KeyboardInterrupt

        server = Interrupted(port=18767)
        self.assertEqual(launcher.run(self.config, open_browser=False,
                                      opener=Mock(),
                                      factory=lambda *args, **kwargs: server), 0)
        self.assertEqual(server.close_count, 1)
        endpoint = launcher.AppInstance(self.config.state_db).endpoint
        self.assertFalse(endpoint.exists())
        with launcher.AppInstance(self.config.state_db).lock:
            pass

    def test_duplicate_opens_existing_url_and_skips_service(self):
        first = launcher.AppInstance(self.config.state_db)
        first.acquire()
        self.addCleanup(first.close)
        with settings_service() as service:
            port = service.server_port
            first.write_endpoint(port)
            opened = []
            with patch.object(launcher, 'bind_server') as bind, \
                    patch.object(launcher, 'notify') as notify:
                self.assertEqual(launcher.run(self.config, opener=opened.append), 0)
            bind.assert_not_called()
            notify.assert_not_called()
        self.assertEqual(opened, [f'http://127.0.0.1:{port}/'])

    def test_duplicate_without_reachable_service_notifies(self):
        first = launcher.AppInstance(self.config.state_db)
        first.acquire()
        self.addCleanup(first.close)
        first.write_endpoint(18768)  # nothing listens on this port
        with patch.object(launcher, 'bind_server') as bind, \
                patch.object(launcher, 'notify') as notify, \
                patch.object(launcher.time, 'sleep'):
            self.assertEqual(launcher.run(self.config, opener=Mock()), 0)
        bind.assert_not_called()
        notify.assert_called_once()
        message = notify.call_args.args[0]
        self.assertIn('已经在运行', message)
        self.assertIn(launcher.DEFAULT_URL, message)

    def test_startup_job_busy_notifies_and_releases_instance(self):
        with JobLock(self.config.state_db):
            with patch.object(launcher, 'bind_server') as bind, \
                    patch.object(launcher, 'notify') as notify, \
                    patch.object(launcher.time, 'sleep'):
                self.assertEqual(launcher.run(self.config, opener=Mock()), 1)
            bind.assert_not_called()
            notify.assert_called_once()
            self.assertIn('命令行', notify.call_args.args[0])
        with launcher.AppInstance(self.config.state_db).lock:
            pass

    def test_startup_database_error_notifies(self):
        self.config.state_db = self.temp.name
        with patch.object(launcher, 'notify') as notify:
            self.assertEqual(launcher.run(self.config, opener=Mock()), 1)
        notify.assert_called_once()
        self.assertIn('状态库路径', notify.call_args.args[0])

    def test_run_with_real_service_opens_browser_and_releases_locks(self):
        from bunkrdl.web import make_server
        server = make_server(self.config, host='127.0.0.1', port=0)
        opened = []

        def opener(url):
            opened.append(url)
            server.shutdown()

        self.assertEqual(launcher.run(self.config, opener=opener,
                                      factory=lambda *args, **kwargs: server), 0)
        self.assertEqual(opened, [f'http://127.0.0.1:{server.server_port}/'])
        endpoint = launcher.AppInstance(self.config.state_db).endpoint
        self.assertFalse(endpoint.exists())
        with JobLock(self.config.state_db), launcher.AppInstance(self.config.state_db).lock:
            pass

    def test_launcher_has_no_webview_dependency(self):
        source = Path(launcher.__file__).read_text(encoding='utf-8')
        self.assertNotIn('webview', source.lower())
        for name in ('load_webview', 'Desktop', 'WindowAPI', 'create_window',
                     'CONFIRM_SCRIPT', 'close_action', 'apply_close'):
            self.assertFalse(hasattr(launcher, name), name)

    def test_cli_routes_app_before_opening_store(self):
        from bunkrdl import cli
        with patch.object(launcher, 'run', return_value=0) as run:
            self.assertEqual(cli.main(['--db', self.config.state_db, 'app']), 0)
        self.assertEqual(run.call_args.args[0].state_db, self.config.state_db)
        self.assertFalse(Path(self.config.state_db).exists())


if __name__ == '__main__':
    unittest.main()
