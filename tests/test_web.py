"""Offline web contracts; other v3 modules are replaced with fakes."""

import os
import tempfile

# Keep the request log and the default state db out of the real home.
os.environ["BUNKRDL_HOME"] = os.path.join(tempfile.gettempdir(), f"bunkrdl-tests-{os.getpid()}")

import contextlib
import copy
import http.client
import io
import json
import re
import socket
import sys
import threading
import time
import types
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import Request, urlopen

import bunkrdl
import bunkrdl.downloader
from bunkrdl.config import Config, EDITABLE_CONFIG_KEYS, load_config
from bunkrdl.models import (Album, AlbumFile, AlbumSummary, ChallengeRequired, FileRecord,
                            JobBusy, RateLimited, ReconcileResult)
from bunkrdl.store import Store
from bunkrdl.web import (PAGE, _BODY_LIMIT, _MAX_CONNECTIONS, _MAX_SSE_CONNECTIONS,
                         load_page, make_server)
from bunkrdl.worktypes import Busy, EnqueueResult, INTERRUPTED, ItemResult, WorkItem


class FakeStore:
    def __init__(self):
        self.albums = {i: Album(i, '相册 '+i, 'https://bunkr.cr/a/'+i) for i in ('abc', 'other')}
        self.records = [FileRecord('1', '同名.jpg', 's1', '/f/s1', size=10, kind='image', album_id='abc'),
                        FileRecord('2', '视频.mp4', 's2', '/f/s2', size=20, kind='video', album_id='abc',
                                   status='failed', last_error='连接超时'),
                        FileRecord('3', '同名.jpg', 's3', '/f/s3', kind='image', album_id='abc',
                                   status='exported', link_url='https://cdn.example/3', link_expires=time.time()+3600),
                        FileRecord('1', '其他.jpg', 'o1', '/f/o1', album_id='other')]
        self.meta, self.hidden, self.work = {}, set(), []
        self.closed = False
        self.trace = []

    def get_album(self, ident):
        return self.albums.get(ident)

    def get_album_meta(self, ident):
        album = self.albums.get(ident)
        return {'album_id': ident, 'title': album.title, 'url': album.url} if album else None

    def list_files(self, ident):
        return [r for r in self.records if r.album_id == ident]

    def list_albums(self, include_hidden=False):
        return [AlbumSummary(a.album_id, a.title, a.url,
                             {s: sum(r.status == s for r in self.list_files(a.album_id))
                              for s in ('pending', 'downloading', 'done', 'failed', 'exported', 'skipped')})
                for a in self.albums.values() if include_hidden or a.album_id not in self.hidden]

    def list_work_items(self):
        return list(self.work)

    def upsert_album(self, album):
        self.albums[album.album_id] = album

    def set_album_hidden(self, ident, hidden):
        self.trace.append(('hidden', ident, hidden))
        self.hidden.add(ident) if hidden else self.hidden.discard(ident)

    def get_meta(self, key):
        return self.meta.get(key)

    def set_meta(self, key, value):
        self.meta[key] = value

    def remember_action(self, album_id, file_id, action):
        self.set_meta(f'web:{album_id}:last_action:{file_id}', action)

    def update_files(self, updates):
        for album_id, ident, changes in updates:
            record = next(r for r in self.records if (r.album_id, r.file_id) == (album_id, ident))
            for key, value in changes.items():
                setattr(record, key, value)

    def close(self):
        self.trace.append('store-close')
        self.closed = True


class FakeCoordinator:
    def __init__(self, config, db_path, store, client_factory):
        self.config, self.db_path, self.store, self.client_factory = config, db_path, store, client_factory
        self.started = self.closed = False
        self.calls, self.busy = [], set()
        self.throttle = object()
        self.data = dict(paused=False, pause_kind=None, pause_reason=None, stopping=False,
                         lanes={k: dict(setting=v, effective=v, cooldown_until=None)
                                for k, v in [('image', 4), ('video', 2)]}, active=[], speed=0,
                         queued=0, queued_by_album={}, consecutive_failures=0, recent_failures=[])
        self.event_list = []
        self.cooldown = 0
        self.enqueue = Mock(return_value=EnqueueResult(2, 1, 1, 1, 1, [7, 8]))
        self.retry_failed = Mock(return_value=EnqueueResult(added=1))
        self.cancel_queued = Mock(return_value=2)
        self.purge_album = Mock(return_value=3)
        self.purge_files = Mock(return_value=2)

    def cooldown_remaining(self):
        return self.cooldown

    def register_rate_limit(self, retry_after=None):
        self.calls.append(('rate_limit', retry_after))
        self.cooldown = 120
        return 220

    def start(self):
        self.started = True

    def close(self):
        self.store.trace.append('coordinator-close')
        self.closed = True

    def snapshot(self):
        return copy.deepcopy(self.data)

    def events(self, since=0):
        return {'events': [e for e in self.event_list if e['sequence'] > since],
                'next': max([since] + [e['sequence'] for e in self.event_list])}

    def mutate(self, fn, file_keys=()):
        self.calls.append(('mutate', tuple(file_keys)))
        if set(file_keys) & self.busy:
            raise Busy('忙')
        return fn()

    def ensure_album_idle(self, album_id):
        if any(w.album_id == album_id for w in self.store.work):
            raise Busy('这个相册还有排队或正在处理的文件，请等待结束或取消排队后再添加')

    def ensure_files_idle(self, file_keys):
        if set(file_keys) & self.busy:
            raise Busy('选中的文件正在处理或排队，请等待结束或取消后再操作')

    def pause_for_challenge(self):
        return self.pause_all('challenge')

    def new_client(self):
        return self.client_factory(self.throttle)

    def cancel_album(self, ident):
        self.store.trace.append(('cancel', ident))
        return 2

    def pause_all(self, reason='user'):
        self.data.update(paused=True, pause_kind=reason)
        return self.snapshot()

    def resume_all(self):
        self.data.update(paused=False, pause_kind=None)
        return self.snapshot()

    def set_concurrency(self, lane, value):
        self.calls.append(('concurrency', lane, value))
        self.data['lanes'][lane]['setting'] = value
        return self.snapshot()


class WebTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.config = Config(state_db=str(Path(self.tmp.name)/'state.db'))
        self.store = FakeStore()
        self.flows = types.SimpleNamespace(album_dest=Mock(return_value='downloads/相册 [abc]'),
            check_folder=Mock(return_value=ReconcileResult(completed=['1'], missing=['2'],
                                                         mismatched=['3'], unverified=['4'])),
            prescan_folder=Mock(return_value={}),
            pick_folder=Mock(return_value=None), open_folder=Mock(),
            hand_back=Mock(return_value=2))
        self.export = types.SimpleNamespace(download_url=Mock(return_value='https://cdn.example/3?n=name'))
        self.client = Mock()
        self.client.get_album.return_value = Album('new', '新相册', 'https://bunkr.cr/a/new')
        self.client.get_file.return_value = AlbumFile('single', '单文件.jpg', 'slug', '/f/slug')
        self.client_class = Mock(return_value=self.client)
        self.modules = {'bunkrdl.flows': self.flows, 'bunkrdl.export': self.export,
                        'bunkrdl.jobqueue': types.SimpleNamespace(Coordinator=FakeCoordinator),
                        'bunkrdl.resolver': types.SimpleNamespace(BunkrClient=self.client_class)}
        self.patcher = patch.dict(sys.modules, self.modules)
        self.patcher.start()
        self.addCleanup(self.patcher.stop)
        self.server = make_server(self.config, self.store, port=0)
        self.q = self.server.coordinator
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={'poll_interval': .01})
        self.thread.start()
        self.addCleanup(self.stop)

    def stop(self):
        self.server.shutdown()
        self.thread.join(2)
        self.server.server_close()

    def request(self, path, body=None, *, raw=None, headers=None):
        data = raw if raw is not None else json.dumps(body).encode() if body is not None else None
        req = Request(f'http://127.0.0.1:{self.server.server_port}'+path, data=data,
                      headers={'Content-Type': 'application/json', **(headers or {})})
        try:
            response = urlopen(req, timeout=3)
        except HTTPError as exc:
            response = exc
        with response:
            raw = response.read().decode('utf-8')
            return response.status, json.loads(raw) if 'application/json' in response.headers['Content-Type'] else raw

    def test_state_combines_snapshot_events_sidebar_and_persisted_pause(self):
        self.q.data.update(paused=True, pause_kind='failures', pause_reason='连续 3 个文件失败',
                           queued=2, queued_by_album={'abc': 2})
        self.q.event_list = [{'sequence': 1, 'type': 'failed'}, {'sequence': 3, 'type': 'paused'}]
        status, data = self.request('/api/state?since=1')
        self.assertEqual(status, 200)
        self.assertEqual(set(data), {'snapshot', 'events', 'next', 'albums'})
        self.assertEqual(data['events'], [{'sequence': 3, 'type': 'paused'}])
        self.assertEqual(data['next'], 3)
        self.assertEqual(data['snapshot']['pause_reason'], '连续 3 个文件失败')
        self.assertEqual((data['albums'][0]['failed'], data['albums'][0]['queued'], data['albums'][0]['status']), (1, 2, '已暂停'))
        for query in ('-1', 'x', '', '1&since=2'):
            self.assertEqual(self.request('/api/state?since='+query)[0], 400)
        self.store.records[0].status = 'done'
        self.assertEqual(self.request('/api/state')[1]['albums'][0]['percent'], 33)

    def test_state_passes_gate_health_and_deferred_and_shows_cooling(self):
        self.q.data.update(gate={'cooling': True, 'remaining': 30},
                           host_health={'cdn.example': {'dead': True}},
                           deferred={'abc': 2}, queued=1, queued_by_album={'abc': 1})
        status, data = self.request('/api/state')
        self.assertEqual(status, 200)
        self.assertEqual(data['gate'], {'cooling': True, 'remaining': 30})
        self.assertEqual(data['host_health'], {'cdn.example': {'dead': True}})
        self.assertEqual(data['deferred'], {'abc': 2})
        self.assertEqual(data['albums'][0]['status'], '冷却中')
        self.q.data.update(paused=True, queued=1)
        self.assertEqual(self.request('/api/state')[1]['albums'][0]['status'], '已暂停')

    def test_failed_files_can_be_filtered_by_translated_reason(self):
        status, data = self.request('/api/albums/abc?filter=failed&reason=' + quote('连接超时'))
        self.assertEqual(status, 200)
        self.assertEqual([item['file_id'] for item in data['files']], ['2'])
        self.assertEqual((data['total_filtered'], data['total']), (1, 3))
        self.assertEqual(data['error_summary'], [{'reason': '连接超时', 'count': 1}])
        data = self.request('/api/albums/abc?filter=failed&reason=' + quote('服务器繁忙（503）'))[1]
        self.assertEqual(data['files'], [])
        self.assertEqual(data['total_filtered'], 0)
        self.assertEqual(self.request('/api/albums/abc?reason=a&reason=b')[0], 400)

    def test_queue_listing_enriches_titles_and_names(self):
        self.store.work = [WorkItem(1, 'abc', '1', 'download', 1),
                           WorkItem(2, 'other', '1', 'link', 2)]
        status, data = self.request('/api/queue')
        self.assertEqual(status, 200)
        self.assertEqual(data['total'], 2)
        self.assertEqual([(item['album_title'], item['name']) for item in data['items']],
                         [('相册 abc', '同名.jpg'), ('相册 other', '其他.jpg')])
        self.q.list_queue = Mock(return_value=[
            {'work_id': 9, 'album_id': 'abc', 'file_id': '1', 'action': 'link',
             'state': 'queued', 'name': '队列里的名字', 'album_title': '队列相册'}])
        data = self.request('/api/queue')[1]
        self.q.list_queue.assert_called_once_with(limit=200)
        self.assertEqual(data, {'items': [{'work_id': 9, 'album_id': 'abc', 'file_id': '1',
                                           'action': 'link', 'state': 'queued',
                                           'name': '队列里的名字', 'album_title': '队列相册'}],
                                 'total': 1})

    def test_queue_cancel_all_or_one_album(self):
        self.store.work = [WorkItem(1, 'abc', '1', 'download', 1),
                           WorkItem(2, 'other', '1', 'download', 2)]
        self.q.cancel_queued = Mock(side_effect=lambda ident, ids: len(ids))
        status, data = self.request('/api/queue/cancel', {'all': True})
        self.assertEqual((status, data['cancelled']), (200, 2))
        self.assertEqual(sorted(tuple(call.args) for call in self.q.cancel_queued.call_args_list),
                         [('abc', ['1']), ('other', ['1'])])
        self.q.cancel_queued.reset_mock()
        status, data = self.request('/api/queue/cancel', {'album_id': 'other'})
        self.assertEqual((status, data['cancelled']), (200, 1))
        self.q.cancel_queued.assert_called_once_with('other', ['1'])
        self.store.work = []
        status, data = self.request('/api/queue/cancel', {'all': True})
        self.assertEqual((status, data['cancelled']), (200, 0))
        for body in ({}, {'all': False}, {'all': True, 'album_id': 'abc'},
                     {'album_id': ''}, {'album_id': 1}, {'all': 'yes'}):
            self.assertEqual(self.request('/api/queue/cancel', body)[0], 400)

    def test_queue_cancel_prefers_the_atomic_coordinator_helper(self):
        self.q.cancel_all_queued = Mock(return_value=2)
        status, data = self.request('/api/queue/cancel', {'all': True})
        self.assertEqual((status, data['cancelled']), (200, 2))
        self.q.cancel_all_queued.assert_called_once_with(None)
        self.q.cancel_queued.assert_not_called()
        self.q.cancel_all_queued.reset_mock()
        status, data = self.request('/api/queue/cancel', {'album_id': ' abc '})
        self.assertEqual((status, data['cancelled']), (200, 2))
        self.q.cancel_all_queued.assert_called_once_with('abc')
        self.q.cancel_all_queued.return_value = 0
        data = self.request('/api/queue/cancel', {'all': True})[1]
        self.assertEqual(data['cancelled'], 0)
        self.assertIn('没有排队中', data['message'])

    def test_queue_total_is_not_truncated_by_the_page_limit(self):
        self.q.list_queue = Mock(return_value=[
            {'work_id': 9, 'album_id': 'abc', 'file_id': '1', 'action': 'link',
             'state': 'queued', 'name': '队列里的名字', 'album_title': '队列相册'}])
        self.q.data['queued'] = 250
        status, data = self.request('/api/queue')
        self.assertEqual(status, 200)
        self.assertEqual(data['total'], 250)
        self.assertEqual(len(data['items']), 1)

    def test_dismiss_pause_prefers_coordinator_then_falls_back(self):
        self.q.data.update(paused=True, pause_kind='failures', queued=0)
        status, data = self.request('/api/queue/dismiss-pause', {})
        self.assertEqual(status, 200)
        self.assertFalse(data['state']['paused'])
        self.q.data.update(paused=True, pause_kind='failures', queued=1)
        data = self.request('/api/queue/dismiss-pause', {})[1]
        self.assertTrue(data['state']['paused'])
        custom = {'paused': False, 'manual': True, 'queued': 0}
        self.q.dismiss_auto_pause = Mock(return_value=custom)
        data = self.request('/api/queue/dismiss-pause', {})[1]
        self.assertEqual(data['state'], custom)
        self.q.dismiss_auto_pause.assert_called_once_with()

    def test_hosts_clear_prefers_coordinator_then_downloader(self):
        with patch('bunkrdl.downloader.clear_host_health') as clear:
            status, data = self.request('/api/hosts/clear', {})
            self.assertEqual((status, data['ok']), (200, True))
            clear.assert_called_once_with(None)
        self.q.data['host_health'] = {'cdn.example': {'dead': True}}
        with patch('bunkrdl.downloader.clear_host_health') as clear:
            data = self.request('/api/hosts/clear', {'host': ' cdn.example '})[1]
            clear.assert_called_once_with('cdn.example')
        self.assertEqual(data['host_health'], {'cdn.example': {'dead': True}})
        self.q.clear_host_health = Mock(return_value=[{'host': 'cdn.example', 'remaining': 0}])
        data = self.request('/api/hosts/clear', {'host': 'cdn.example'})[1]
        self.q.clear_host_health.assert_called_once_with('cdn.example')
        self.assertEqual(data['host_health'], [{'host': 'cdn.example', 'remaining': 0}])
        # An empty list from the coordinator must stay an empty list, not {}.
        self.q.clear_host_health = Mock(return_value=[])
        data = self.request('/api/hosts/clear', {'host': 'cdn.example'})[1]
        self.assertEqual(data['host_health'], [])
        self.assertEqual(self.request('/api/hosts/clear', {'host': 3})[0], 400)

    def test_successful_file_changes_prune_old_failures(self):
        self.q.prune_failure = Mock()
        target = Path(self.tmp.name) / 'confirmed.jpg'
        target.write_bytes(b'confirmed')
        self.store.records[0].local_path = str(target)
        self.assertEqual(self.request('/api/albums/abc/mark-done', {'file_ids': ['1']})[0], 200)
        self.assertEqual(self.request('/api/albums/abc/skip', {'file_ids': ['2']})[0], 200)
        self.assertEqual(self.request('/api/albums/abc/handback', {'file_ids': ['3']})[0], 200)
        self.assertEqual(self.request('/api/albums/abc/remove', {})[0], 200)
        self.assertEqual([entry.args for entry in self.q.prune_failure.call_args_list],
                         [('abc', ['1']), ('abc', ['2']), ('abc', ['3']),
                          ('abc', ['1', '2', '3'])])

    def test_idle_shutdown_waits_for_inflight_requests(self):
        self.server._inflight = 1
        self.server._seen_client = True
        self.server._last_empty_at = time.monotonic() - 100
        self.assertFalse(self.server.should_idle_shutdown(idle_timeout=1, startup_grace=1))
        self.server._inflight = 0
        self.assertTrue(self.server.should_idle_shutdown(idle_timeout=1, startup_grace=1))
        self.q.data.update(queued=1)
        self.assertFalse(self.server.should_idle_shutdown(idle_timeout=1, startup_grace=1))

    def test_keepalive_uses_separate_slots_from_normal_api(self):
        self.assertLess(_MAX_SSE_CONNECTIONS, _MAX_CONNECTIONS)
        for _ in range(_MAX_CONNECTIONS):
            self.assertTrue(self.server.slots.acquire(timeout=1))
        conn = http.client.HTTPConnection('127.0.0.1', self.server.server_port, timeout=3)
        self.addCleanup(conn.close)
        try:
            conn.request('GET', '/api/keepalive')
            response = conn.getresponse()
            self.assertEqual(response.status, 200)
            self.assertIn(b'connected', response.readline())
            response.close()
        finally:
            for _ in range(_MAX_CONNECTIONS):
                self.server.slots.release()

    def test_detail_has_valid_links_and_album_scoped_ownership(self):
        self.store.work = [WorkItem(1, 'abc', '1', 'download', 1), WorkItem(2, 'other', '2', 'download', 2)]
        self.q.data['active'] = [{'work_id': 3, 'album_id': 'abc', 'file_id': '2', 'action': 'download',
                                  'bytes': 5, 'total': 20, 'speed': 1}]
        status, data = self.request('/api/albums/abc')
        self.assertEqual(status, 200)
        files = data['files']
        self.assertTrue(files[0]['queued'])
        self.assertTrue(files[1]['active'])
        self.assertEqual(files[1]['progress']['bytes'], 5)
        self.assertIsNone(files[0]['download_url'])
        self.assertIn('?n=', files[2]['download_url'])
        self.assertNotIn('link_url', files[2])
        self.assertEqual(self.export.download_url.call_args.args[2], {'1': '同名.jpg', '2': '视频.mp4', '3': '同名 (2).jpg'})
        self.assertEqual(self.q.calls, [])

    def test_detail_reports_kind_counts_and_error_summary(self):
        status, data = self.request('/api/albums/abc')
        self.assertEqual(status, 200)
        self.assertEqual(data['kind_counts'], {'image': 2, 'video': 1})
        self.assertEqual(data['error_summary'], [{'reason': '连接超时', 'count': 1}])
        # 英文错误在汇总里同样转成中文，且不泄露请求细节。
        self.store.records[0].status = 'failed'
        self.store.records[0].last_error = 'HTTP 503 from https://cdn.example/a?token=secret'
        data = self.request('/api/albums/abc')[1]
        reasons = {row['reason']: row['count'] for row in data['error_summary']}
        self.assertEqual(reasons.get('服务器繁忙（503）'), 1)
        for reason in reasons:
            self.assertNotIn('token', reason)
            self.assertNotIn('https://', reason)

    def test_expired_unknown_and_nonexported_links_are_not_exposed(self):
        for expiry in (None, time.time()-1):
            self.store.records[2].link_expires = expiry
            self.assertIsNone(self.request('/api/albums/abc')[1]['files'][2]['download_url'])
        self.store.records[2].link_expires = time.time()+3600
        self.store.records[2].status = 'failed'
        self.assertIsNone(self.request('/api/albums/abc')[1]['files'][2]['download_url'])
        self.export.download_url.assert_not_called()

    def test_add_restore_and_single_file_go_through_mutate(self):
        self.store.hidden.add('new')
        status, data = self.request('/api/albums', {'url': 'https://bunkr.cr/a/new'})
        self.assertEqual((status, data['album_id']), (200, 'new'))
        self.assertNotIn('new', self.store.hidden)
        self.assertEqual(self.q.calls, [('mutate', ())])
        self.flows.album_dest.assert_called_with(self.config, self.store.albums['new'], store=self.store)
        self.client_class.assert_called_with(self.config, throttle=self.q.throttle, fail_fast=True)
        self.client.session.close.assert_called_once()
        self.assertEqual(self.request('/api/albums', {'url': 'file-slug'})[1]['album_id'], 'file-slug')
        self.client.get_file.assert_called_with('https://bunkr.cr/f/slug')
        self.assertEqual(self.request('/api/albums', {'url': 'not a link'})[0], 400)

    def test_enqueue_and_retry_forward_actions_and_result(self):
        self.store.get_album = Mock(side_effect=AssertionError('不应加载整个相册'))
        status, data = self.request('/api/albums/abc/enqueue', {'file_ids': ['1', '1', '2'], 'action': 'link'})
        self.assertEqual(status, 200)
        self.assertEqual(data, dict(added=2, already=1, replaced=1, busy=1, not_applicable=1, work_ids=[7, 8]))
        self.q.enqueue.assert_called_with('abc', ['1', '2'], 'link')
        self.assertEqual(self.request('/api/albums/abc/retry-failed', {})[1]['added'], 1)
        self.q.retry_failed.assert_called_with('abc')
        for body in ({'file_ids': ['1'], 'action': 'links'}, {'file_ids': [], 'action': 'download'},
                     {'file_ids': ['missing'], 'action': 'download'}, {'file_ids': [2], 'action': 'link'}):
            self.assertEqual(self.request('/api/albums/abc/enqueue', body)[0], 400)

    def test_cancel_queue_endpoint_forwards_ids_and_rejects_running(self):
        status, data = self.request('/api/albums/abc/cancel-queue',
                                    {'file_ids': ['1', '1', '2']})
        self.assertEqual((status, data['cancelled']), (200, 2))
        self.q.cancel_queued.assert_called_with('abc', ['1', '2'])
        self.q.cancel_queued.side_effect = Busy('正在处理，请稍后或使用“暂停全部”')
        status, data = self.request('/api/albums/abc/cancel-queue', {'file_ids': ['2']})
        self.assertEqual(status, 409)
        self.assertIn('正在处理', data['error'])
        for body in ({'file_ids': []}, {'file_ids': ['missing']}, {'file_ids': [1]}):
            self.assertEqual(self.request('/api/albums/abc/cancel-queue', body)[0], 400)
        self.assertEqual(self.q.cancel_queued.call_count, 2)

    def test_album_id_with_file_prefix_is_not_a_single_file(self):
        self.assertEqual(self.request('/api/albums', {'url': 'https://bunkr.cr/a/file-example'})[0], 200)
        self.client.get_album.assert_called_once_with('https://bunkr.cr/a/file-example')
        self.client.get_file.assert_not_called()

    def test_add_album_honours_the_shared_cooldown_before_any_request(self):
        self.q.cooldown = 90.4
        status, data = self.request('/api/albums', {'url': 'https://bunkr.cr/a/new'})
        self.assertEqual(status, 429)
        self.assertIn('建议等待 91 秒', data['error'])
        self.assertEqual(data['retry_after'], 91)
        self.client.get_album.assert_not_called()
        self.client_class.assert_not_called()
        self.assertEqual(self.q.calls, [])
        # Bad input is still a parameter error, not a cooldown answer.
        self.assertEqual(self.request('/api/albums', {'url': 'not a link'})[0], 400)
        self.assertEqual(self.request('/api/albums', {})[0], 400)

    def test_add_album_rate_limit_is_registered_on_the_gate(self):
        self.client.get_album.side_effect = RateLimited('HTTP 429', retry_after=45)
        status, data = self.request('/api/albums', {'url': 'https://bunkr.cr/a/new'})
        self.assertEqual(status, 429)
        self.assertIn('建议等待 120 秒', data['error'])
        self.assertEqual(self.q.calls[-1], ('rate_limit', 45))
        self.client.session.close.assert_called_once()
        for word in ('迅雷链接', '导出', '回补', '模式 A', '模式 B'):
            self.assertNotIn(word, data['error'])

    def test_legacy_errors_are_chinese_and_failed_add_closes_session(self):
        self.store.records[0].last_error = 'Server under maintenance'
        self.assertEqual(self.request('/api/albums/abc')[1]['files'][0]['last_error'],
                         '服务器维护中，稍后点“重试失败的”')
        self.client.get_album.side_effect = ValueError('无效相册')
        self.assertEqual(self.request('/api/albums', {'url': 'https://bunkr.cr/a/new'})[0], 400)
        self.client.session.close.assert_called_once()
        self.assertNotIn('new', self.store.albums)

    def test_remove_cancels_and_hides_in_one_mutate(self):
        self.assertEqual(self.request('/api/albums/abc/remove', {})[1]['cancelled'], 2)
        self.assertEqual(self.store.trace[:2], [('cancel', 'abc'), ('hidden', 'abc', True)])
        self.assertEqual(self.q.calls, [('mutate', ())])
        self.assertIsNotNone(self.store.get_album('abc'))
        self.assertEqual(len(self.store.list_files('abc')), 3)
        self.assertEqual([a['id'] for a in self.request('/api/state')[1]['albums']], ['other'])

    def test_remove_does_nothing_when_the_task_lock_is_busy(self):
        self.q.mutate = Mock(side_effect=JobBusy('已有其他任务运行中'))
        status, data = self.request('/api/albums/abc/remove', {})
        self.assertEqual(status, 409)
        self.assertIn('稍后再操作', data['error'])
        self.assertNotIn(('cancel', 'abc'), self.store.trace)
        self.assertEqual([r.status for r in self.store.list_files('abc')], ['pending', 'failed', 'exported'])

    def test_skip_busy_is_409_and_other_album_untouched(self):
        self.q.busy.add(('abc', '1'))
        self.assertEqual(self.request('/api/albums/abc/skip', {'file_ids': ['1']})[0], 409)
        self.assertEqual(self.store.records[0].status, 'pending')
        self.q.busy.clear()
        self.assertEqual(self.request('/api/albums/abc/skip', {'file_ids': ['1']})[1]['updated'], 1)
        self.assertEqual(self.store.records[0].status, 'skipped')
        self.assertEqual(self.store.records[-1].status, 'pending')
        self.assertEqual(self.q.calls[-1], ('mutate', (('abc', '1'),)))

    def test_mark_done_retains_path_and_ownership_protection(self):
        target = Path(self.tmp.name)/'confirmed.jpg'
        target.write_bytes(b'confirmed')
        body = {'file_ids': ['1'], 'paths': {'1': str(target)}}
        self.store.records[-1].local_path = str(target)
        self.assertEqual(self.request('/api/albums/abc/mark-done', body)[0], 400)
        self.store.records[-1].local_path = None
        self.assertEqual(self.request('/api/albums/abc/mark-done', body)[1]['updated'], 1)
        self.assertEqual(self.store.records[0].status, 'done')
        self.assertEqual(self.request('/api/albums/abc/mark-done', {'file_ids': ['2']})[0], 400)
        self.q.busy.add(('abc', '1'))
        self.assertEqual(self.request('/api/albums/abc/mark-done', body)[0], 409)

    def test_check_guards_whole_album_and_remembers_folder(self):
        self.q.busy.add(('abc', '3'))
        self.assertEqual(self.request('/api/albums/abc/check', {'folder': 'external'})[0], 409)
        self.flows.check_folder.assert_not_called()
        self.assertEqual(self.store.meta, {})
        self.q.busy.clear()
        status, data = self.request('/api/albums/abc/check', {'folder': ' external '})
        self.assertEqual(status, 200)
        self.assertEqual(data['failed_ids'], ['2', '3'])
        self.assertEqual(data['unverified'], ['4'])
        self.assertEqual(self.q.calls[-1], ('mutate', (('abc', '1'), ('abc', '2'), ('abc', '3'))))
        self.assertEqual(self.store.meta, {'web:abc:folder': 'external'})
        self.flows.prescan_folder.assert_called_once_with(self.store, 'abc', 'external')
        self.flows.check_folder.assert_called_with(self.store, 'abc', 'external', checks={})
        self.assertEqual(self.request('/api/albums/abc')[1]['folder'], 'external')
        self.assertEqual(self.request('/api/albums/abc/check', {'folder': ''})[0], 400)

    def test_folder_apis(self):
        active = []
        original_mutate = self.q.mutate

        def tracked_mutate(fn, file_keys=()):
            active.append(True)
            try:
                return original_mutate(fn, file_keys)
            finally:
                active.pop()

        self.q.mutate = tracked_mutate
        seen = []
        self.flows.open_folder.side_effect = lambda path: seen.append((path, bool(active)))
        self.assertEqual(self.request('/api/albums/abc/open-folder', {})[0], 200)
        self.assertEqual(seen, [('downloads/相册 [abc]', False)])
        self.flows.album_dest.assert_called_with(self.config, self.store.albums['abc'], store=self.store)
        self.assertEqual(self.q.calls[-1], ('mutate', ()))
        self.assertEqual(self.request('/api/pick-folder', {})[1], {'path': None})
        self.flows.pick_folder.return_value = 'external'
        self.assertEqual(self.request('/api/pick-folder', {'initial': 'old'})[1], {'path': 'external'})
        self.flows.pick_folder.assert_called_with('old')
        self.assertEqual(self.request('/api/pick-folder', {'initial': 3})[0], 400)

    def test_pause_resume_and_concurrency_validation(self):
        self.assertTrue(self.request('/api/queue/pause', {})[1]['paused'])
        self.assertFalse(self.request('/api/queue/resume', {})[1]['paused'])
        for lane, value in [('image', 6), ('video', 3)]:
            self.assertEqual(self.request('/api/queue/concurrency', {'lane': lane, 'value': value})[0], 200)
        for lane, value in [('image', 7), ('video', 4), ('image', 0), ('video', True), ('video', '2'), ('x', 1)]:
            self.assertEqual(self.request('/api/queue/concurrency', {'lane': lane, 'value': value})[0], 400)

    def test_purge_endpoints_validate_and_forward(self):
        status, data = self.request('/api/albums/abc/purge', {})
        self.assertEqual((status, data['deleted']), (200, 3))
        self.assertIn('磁盘上已下载的文件未删除', data['message'])
        self.q.purge_album.assert_called_with('abc')
        status, data = self.request('/api/albums/abc/files/delete', {'file_ids': ['1', '1', '2']})
        self.assertEqual((status, data['deleted']), (200, 2))
        self.q.purge_files.assert_called_with('abc', file_ids=['1', '2'])
        self.q.purge_files.reset_mock()
        self.assertEqual(self.request('/api/albums/abc/files/delete',
                                      {'statuses': ['done', 'done', 'skipped']})[0], 200)
        self.q.purge_files.assert_called_with('abc', statuses=['done', 'skipped'])
        self.q.purge_files.reset_mock()
        self.assertEqual(self.request('/api/albums/abc/files/delete',
                                      {'file_ids': ['1', '2'], 'statuses': ['done']})[0], 200)
        self.q.purge_files.assert_called_with('abc', file_ids=['1', '2'], statuses=['done'])
        self.q.purge_files.reset_mock()
        for body in ({}, {'file_ids': []}, {'file_ids': ['missing']}, {'file_ids': [1]},
                     {'statuses': []}, {'statuses': ['nope']}, {'statuses': 'done'}):
            with self.subTest(body=body):
                self.assertEqual(self.request('/api/albums/abc/files/delete', body)[0], 400)
        self.q.purge_files.assert_not_called()
        self.assertEqual(self.request('/api/albums/missing/purge', {})[0], 404)
        self.assertEqual(self.request('/api/albums/missing/files/delete', {'statuses': ['done']})[0], 404)
        self.q.purge_album.side_effect = Busy('还有文件在排队或处理，请先取消排队或暂停后再清除')
        status, data = self.request('/api/albums/abc/purge', {})
        self.assertEqual(status, 409)
        self.assertIn('排队或处理', data['error'])

    def test_transport_guards_and_unknown_routes(self):
        for host in ('evil.example', '127.0.0.1.evil', 'localhost@evil', '[::1]'):
            self.assertEqual(self.request('/', headers={'Host': host})[0], 403)
            self.assertEqual(self.request('/api/queue/pause', {}, headers={'Host': host})[0], 403)
        self.assertEqual(self.request('/', headers={'Host': 'localhost:1234'})[0], 200)
        for raw in (b'{', b'[]', b'null', b'"abc"', b'\xff'):
            self.assertEqual(self.request('/api/albums', raw=raw)[0], 400)
        self.assertEqual(self.request('/api/albums', raw=b'{}', headers={'Content-Type': 'text/plain'})[0], 415)
        # 正文大小刚等于上限时不因过大被拒，只是 JSON 无效。
        self.assertEqual(self.request('/api/albums', raw=b' '*_BODY_LIMIT)[0], 400)
        self.assertEqual(self.request('/api/albums', raw=b' '*(_BODY_LIMIT+1))[0], 413)
        for path in ('/unknown', '/api/albums/missing', '/api/albums/missing/skip', '/api/albums/abc/unknown'):
            self.assertEqual(self.request(path, {} if path.endswith(('skip', 'unknown')) else None)[0], 404)

    def test_api_checks_origin_and_fetch_site(self):
        port = self.server.server_port
        for headers in ({'Origin': 'https://evil.example'}, {'Origin': 'null'},
                        {'Origin': f'http://localhost:{port + 1}'},
                        {'Sec-Fetch-Site': 'cross-site', 'Origin': f'http://localhost:{port}'}):
            with self.subTest(headers=headers):
                self.assertEqual(self.request('/api/%73tate', headers=headers)[0], 403)
                self.assertEqual(self.request('/api/queue/pause', {}, headers=headers)[0], 403)
        self.assertFalse(self.q.data['paused'])
        for host in ('127.0.0.1', 'localhost'):
            headers = {'Origin': f'http://{host}:{port}', 'Sec-Fetch-Site': 'same-origin'}
            self.assertEqual(self.request('/api/state', headers=headers)[0], 200)
            self.assertEqual(self.request('/api/queue/pause', {}, headers=headers)[0], 200)

    def test_post_rejects_unsafe_headers_before_reading_body(self):
        for headers in (b'Host: evil',
                        b'Host: localhost\r\nOrigin: https://evil.example',
                        b'Host: localhost\r\nSec-Fetch-Site: cross-site\r\nExpect: 100-continue'):
            with self.subTest(headers=headers), socket.create_connection(
                    ('127.0.0.1', self.server.server_port), timeout=2) as conn:
                conn.sendall(b'POST /api/queue/pause HTTP/1.1\r\n' + headers
                             + b'\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n')
                with conn.makefile('rb') as response:
                    self.assertTrue(response.readline().startswith(b'HTTP/1.1 403 '))
                    self.assertIn(b'Connection: close\r\n', response.read())

    def test_post_drains_body_before_rejecting_media_type(self):
        with socket.create_connection(('127.0.0.1', self.server.server_port), timeout=2) as conn:
            conn.sendall(b'POST /api/queue/pause HTTP/1.0\r\nHost: localhost\r\n'
                         b'Content-Type: text/plain\r\nContent-Length: 2\r\n\r\n{')
            conn.settimeout(.05)
            with self.assertRaises(socket.timeout):
                conn.recv(1)
            conn.sendall(b'}')
            conn.settimeout(2)
            self.assertTrue(conn.recv(1024).startswith(b'HTTP/1.1 415 '))

    def test_duplicate_host_and_invalid_lengths(self):
        for headers in (b'Host: localhost\r\nHost: localhost\r\nContent-Length: 2',
                        b'Host: localhost\r\nContent-Length: -1',
                        b'Host: localhost\r\nContent-Length: 2\r\nContent-Length: 2'):
            with socket.create_connection(('127.0.0.1', self.server.server_port), timeout=2) as conn:
                conn.sendall(b'POST /api/queue/pause HTTP/1.0\r\n'+headers+b'\r\n\r\n{}')
                self.assertRegex(conn.recv(1024), b'HTTP/1.1 (400|403)')

    def test_http_11_keeps_the_connection_open_until_close_is_asked(self):
        def read(conn):
            data = b''
            while b'\r\n\r\n' not in data:
                chunk = conn.recv(4096)
                self.assertTrue(chunk, '连接意外关闭')
                data += chunk
            head, body = data.split(b'\r\n\r\n', 1)
            length = int(re.search(rb'Content-Length: (\d+)', head).group(1))
            while len(body) < length:
                body += conn.recv(4096)
            return head, body[:length]
        with socket.create_connection(('127.0.0.1', self.server.server_port), timeout=2) as conn:
            conn.sendall(b'GET /api/settings HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n')
            head, body = read(conn)
            self.assertIn(b'HTTP/1.1 200', head)
            self.assertIn(b'connection: keep-alive', head.lower())
            self.assertEqual(json.loads(body)['state_db'], self.config.state_db)
            conn.sendall(b'GET /api/settings HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n')
            head, body = read(conn)
            self.assertIn(b'HTTP/1.1 200', head)
            self.assertIn(b'connection: close', head.lower())
            self.assertEqual(conn.recv(1), b'')

    def test_errors_are_json_and_server_survives(self):
        self.q.enqueue.side_effect = RuntimeError('private detail')
        status, data = self.request('/api/albums/abc/enqueue', {'file_ids': ['1'], 'action': 'download'})
        self.assertEqual(status, 500)
        self.assertNotIn('private detail', data['error'])
        self.assertEqual(self.request('/api/state')[0], 200)

    def test_factory_start_close_and_store_ownership(self):
        self.assertTrue(self.q.started)
        self.assertEqual(self.q.db_path, self.config.state_db)
        throttle = object()
        self.q.client_factory(throttle)
        self.client_class.assert_called_with(self.config, throttle=throttle, fail_fast=True)
        self.server.shutdown()
        self.thread.join(2)
        self.server.server_close()
        self.server.server_close()
        self.assertTrue(self.q.closed)
        self.assertFalse(self.store.closed)
        owned = FakeStore()
        with patch.dict(sys.modules, {'bunkrdl.store': types.SimpleNamespace(Store=Mock(return_value=owned))}):
            server = make_server(self.config, port=0)
        server.server_close()
        self.assertEqual(owned.trace[-2:], ['coordinator-close', 'store-close'])

    def test_bind_port_and_start_failure_cleanup(self):
        for host in ('0.0.0.0', 'example.com', '192.168.0.1'):
            with self.assertRaises(ValueError):
                make_server(self.config, self.store, host=host, port=0)
        for port in (-1, 65536, True, '8765'):
            with self.assertRaises(ValueError):
                make_server(self.config, self.store, port=port)
        owned = FakeStore()
        with patch.dict(sys.modules, {'bunkrdl.store': types.SimpleNamespace(Store=Mock(return_value=owned))}):
            with patch.object(FakeCoordinator, 'start', side_effect=RuntimeError('start failed')):
                with self.assertRaises(RuntimeError):
                    make_server(self.config, port=0)
        self.assertEqual(owned.trace[-2:], ['coordinator-close', 'store-close'])

    def head(self, path):
        with urlopen(f'http://127.0.0.1:{self.server.server_port}'+path, timeout=3) as response:
            return response.status, {key.lower(): value for key, value in response.headers.items()}

    def make_static(self, page='<!doctype html><p>静态界面</p>'):
        root = Path(self.tmp.name) / 'static'
        root.mkdir(exist_ok=True)
        (root / 'index.html').write_text(page, encoding='utf-8')
        (root / 'app.css').write_text('body{margin:0}', encoding='utf-8')
        (root / 'app.js').write_text("'use strict';", encoding='utf-8')
        return root

    def test_static_routes_serve_only_the_two_assets(self):
        root = self.make_static()
        with patch('bunkrdl.web.STATIC_DIR', root):
            self.assertEqual(self.request('/'), (200, '<!doctype html><p>静态界面</p>'))
            self.assertEqual(self.request('/index.html'), (200, '<!doctype html><p>静态界面</p>'))
            self.assertEqual(self.request('/static/app.css'), (200, 'body{margin:0}'))
            self.assertEqual(self.request('/static/app.js'), (200, "'use strict';"))
            status, headers = self.head('/static/app.css')
            self.assertEqual((status, headers['content-type']), (200, 'text/css; charset=utf-8'))
            self.assertEqual(headers['content-length'], str(len('body{margin:0}'.encode())))
            self.assertIn("default-src 'none'", headers['content-security-policy'])
            self.assertIn("script-src 'self'; style-src 'self'", headers['content-security-policy'])
            self.assertNotIn("'unsafe-inline'", headers['content-security-policy'])
            self.assertEqual(self.head('/static/app.js')[1]['content-type'],
                             'application/javascript; charset=utf-8')
            self.assertEqual(self.head('/')[1]['content-type'], 'text/html; charset=utf-8')
        for path in ('/static/other.css', '/static/', '/static/index.html',
                     '/static/../app.js', '/static/app.css/../app.js',
                     '/static/%2e%2e/app.js', '/static/app.jsx'):
            with self.subTest(path=path):
                self.assertEqual(self.request(path)[0], 404)

    def test_missing_static_files_fall_back_to_a_placeholder(self):
        empty = Path(self.tmp.name) / 'no-static'
        with patch('bunkrdl.web.STATIC_DIR', empty):
            self.assertIn('本地页面资源尚未就绪', load_page())
            status, body = self.request('/')
            self.assertEqual(status, 200)
            self.assertIn('本地页面资源尚未就绪', body)
            for path in ('/static/app.css', '/static/app.js'):
                self.assertEqual(self.request(path)[0], 404)
        # 仍保留模块级 PAGE 常量，便于旧调用方导入。
        self.assertIsInstance(PAGE, str)
        self.assertTrue(PAGE)

    def test_select_matching_batch_actions_cover_all_filtered_files(self):
        status, data = self.request('/api/albums/abc/skip', {'select_matching': {'filter': 'image'}})
        self.assertEqual((status, data['updated']), (200, 2))
        self.assertEqual([r.status for r in self.store.list_files('abc')],
                         ['skipped', 'failed', 'skipped'])
        # 排队中与正在处理的文件不能就地改状态。
        self.store.work = [WorkItem(1, 'abc', '3', 'download', 1)]
        status, data = self.request('/api/albums/abc/skip', {'select_matching': {'filter': 'all'}})
        self.assertEqual((status, data['updated']), (200, 2))
        self.q.data['active'] = [{'album_id': 'abc', 'file_id': '1', 'action': 'download'}]
        status, data = self.request('/api/albums/abc/skip', {'select_matching': {'filter': 'all'}})
        self.assertEqual((status, data['updated']), (200, 1))
        self.store.work = [WorkItem(1, 'abc', '2', 'download', 1),
                           WorkItem(2, 'abc', '3', 'download', 2)]
        status, data = self.request('/api/albums/abc/skip', {'select_matching': {'filter': 'all'}})
        self.assertEqual(status, 400)
        self.assertIn('没有可操作的文件', data['error'])

    def test_select_matching_cancel_queue_and_enqueue(self):
        self.store.work = [WorkItem(1, 'abc', '1', 'download', 1), WorkItem(2, 'abc', '3', 'link', 2)]
        status, data = self.request('/api/albums/abc/cancel-queue',
                                    {'select_matching': {'filter': 'all'}})
        self.assertEqual((status, data['cancelled']), (200, 2))
        self.q.cancel_queued.assert_called_with('abc', ['1', '3'])
        self.store.work = []
        self.q.cancel_queued.reset_mock()
        status, data = self.request('/api/albums/abc/cancel-queue',
                                    {'select_matching': {'filter': 'all'}})
        self.assertEqual((status, data['cancelled']), (200, 0))
        self.assertIn('没有排队中', data['message'])
        self.q.cancel_queued.assert_not_called()
        status, data = self.request('/api/albums/abc/enqueue',
                                    {'select_matching': {'filter': 'video'}, 'action': 'download'})
        self.assertEqual(status, 200)
        self.q.enqueue.assert_called_with('abc', ['2'], 'download')

    def test_select_matching_handback_and_delete_forward_open_ids(self):
        self.q.purge_files.reset_mock()
        self.q.purge_files.return_value = 2
        self.store.work = [WorkItem(1, 'abc', '2', 'download', 1)]
        status, data = self.request('/api/albums/abc/files/delete',
                                    {'select_matching': {'filter': 'all'}})
        self.assertEqual((status, data['deleted']), (200, 2))
        self.q.purge_files.assert_called_with('abc', file_ids=['1', '3'])
        status, data = self.request('/api/albums/abc/handback', {'select_matching': {'filter': 'image'}})
        self.assertEqual((status, data['updated']), (200, 2))
        self.flows.hand_back.assert_called_with(self.store, 'abc', ['1', '3'])

    def test_select_matching_mark_done_needs_an_existing_local_file(self):
        target = Path(self.tmp.name) / '已下载.jpg'
        target.write_bytes(b'confirmed')
        self.store.records[0].local_path = str(target)
        status, data = self.request('/api/albums/abc/mark-done',
                                    {'select_matching': {'filter': 'all'}})
        self.assertEqual((status, data['updated']), (200, 1))
        self.assertEqual(self.store.records[0].status, 'done')
        self.assertEqual(self.q.calls[-1], ('mutate', (('abc', '1'),)))

    def test_select_matching_rejects_bad_specifications(self):
        for body in ({'select_matching': []}, {'select_matching': {'filter': 'bad'}},
                     {'select_matching': {'q': 3}}, {'select_matching': {'filter': 'all', 'x': 1}},
                     {'select_matching': {'filter': 'all'}, 'file_ids': ['1']}):
            with self.subTest(body=body):
                self.assertEqual(self.request('/api/albums/abc/skip', body)[0], 400)

    def test_target_resolution_shared_across_routes(self):
        both = {'file_ids': ['1'], 'select_matching': {'filter': 'all'}}
        for path, body in (
                ('/api/albums/abc/enqueue', {'action': 'download', **both}),
                ('/api/albums/abc/cancel-queue', both),
                ('/api/albums/abc/files/delete', both),
                ('/api/albums/abc/handback', both),
                ('/api/albums/abc/skip', both)):
            with self.subTest(path=path):
                self.assertEqual(self.request(path, body)[0], 400)
        empty = {'select_matching': {'filter': 'all', 'q': '不存在'}}
        self.assertEqual(self.request('/api/albums/abc/enqueue',
                                      {'action': 'download', **empty})[0], 400)
        self.assertEqual(self.request('/api/albums/abc/skip', empty)[0], 400)
        status, data = self.request('/api/albums/abc/files/delete', empty)
        self.assertEqual((status, data['deleted']), (200, 0))
        self.assertIn('未删除', data['message'])
        self.q.purge_files.assert_not_called()
        status, data = self.request('/api/albums/abc/cancel-queue', empty)
        self.assertEqual((status, data['cancelled']), (200, 0))
        self.assertIn('没有排队中', data['message'])
        self.q.cancel_queued.assert_not_called()

    def test_add_and_refresh_challenge_or_rate_limit_use_shared_gate(self):
        self.client.get_album.side_effect = ChallengeRequired('challenge required')
        status, data = self.request('/api/albums', {'url': 'https://bunkr.cr/a/new'})
        self.assertEqual(status, 502)
        self.assertIn('人机验证', data['error'])
        self.assertEqual((self.q.data['paused'], self.q.data['pause_kind']),
                         (True, 'challenge'))
        self.client.session.close.assert_called_once()
        self.client.session.close.reset_mock()
        self.client.get_album.side_effect = RateLimited('HTTP 429', retry_after=12)
        self.q.data.update(paused=False, pause_kind=None)
        self.q.calls.clear()
        status, data = self.request('/api/albums/abc/refresh', {})
        self.assertEqual(status, 429)
        self.assertIn('建议等待 120 秒', data['error'])
        self.assertEqual(data['retry_after'], 120)
        self.assertEqual(self.q.calls[-1], ('rate_limit', 12))
        self.client.session.close.assert_called_once()
        self.client.get_album.side_effect = ChallengeRequired('challenge required')
        self.q.cooldown = 0
        status, data = self.request('/api/albums/abc/refresh', {})
        self.assertEqual(status, 502)
        self.assertIn('人机验证', data['error'])
        self.assertEqual((self.q.data['paused'], self.q.data['pause_kind']),
                         (True, 'challenge'))

    def test_batch_add_reports_each_link_and_keeps_going(self):
        self.client.get_album.side_effect = [Album('new', '新相册', 'https://bunkr.cr/a/new'),
                                             ValueError('无效相册'),
                                             Album('next', '另一个', 'https://bunkr.cr/a/next')]
        status, data = self.request('/api/albums/batch', {'urls': [
            'https://bunkr.cr/a/new', '   ', 'https://bunkr.cr/a/bad', ' https://bunkr.cr/a/next ']})
        self.assertEqual(status, 200)
        self.assertEqual([item['album_id'] for item in data['added']], ['new', 'next'])
        self.assertEqual(data['added'][0], {'album_id': 'new', 'title': '新相册',
                                            'total': 0, 'new_files': 0})
        self.assertEqual(data['errors'], [{'url': 'https://bunkr.cr/a/bad', 'error': '无效相册'}])
        self.assertIsNone(data['stopped_reason'])
        self.assertEqual(self.client.session.close.call_count, 3)

    def test_batch_add_stops_on_rate_limit_and_challenge(self):
        self.client.get_album.side_effect = RateLimited('HTTP 429', retry_after=30)
        status, data = self.request('/api/albums/batch', {'urls': [
            'https://bunkr.cr/a/a1', 'https://bunkr.cr/a/a2']})
        self.assertEqual(status, 200)
        self.assertEqual(data['added'], [])
        self.assertIn('限速', data['stopped_reason'])
        self.assertEqual(self.q.calls[-1], ('rate_limit', 30))
        self.assertEqual(self.client.get_album.call_count, 1)
        self.client.get_album.reset_mock()
        self.q.cooldown = 0
        self.client.get_album.side_effect = ChallengeRequired('challenge required')
        status, data = self.request('/api/albums/batch', {'urls': [
            'https://bunkr.cr/a/a1', 'https://bunkr.cr/a/a2']})
        self.assertEqual(status, 200)
        self.assertIn('人机验证', data['stopped_reason'])
        self.assertEqual(self.client.get_album.call_count, 1)
        self.assertTrue(self.q.data['paused'])
        self.assertEqual(self.q.data['pause_kind'], 'challenge')
        self.q.cooldown = 50
        status, data = self.request('/api/albums/batch',
                                    {'urls': ['https://bunkr.cr/a/a1']})
        self.assertIn('建议等待 50 秒', data['stopped_reason'])
        self.assertEqual(data['added'], [])

    def test_batch_add_validates_the_url_list(self):
        for body in ({}, {'urls': []}, {'urls': 'https://bunkr.cr/a/x'}, {'urls': ['  ']},
                     {'urls': [1]}, {'urls': ['https://bunkr.cr/a/x']*101}):
            with self.subTest(body=body):
                self.assertEqual(self.request('/api/albums/batch', body)[0], 400)
        self.client.get_album.assert_not_called()

    def test_refresh_merges_new_files_and_keeps_work(self):
        self.client.get_album.return_value = Album('abc', '改名相册', 'https://bunkr.cr/a/abc', [
            AlbumFile('1', '同名.jpg', 's1', '/f/s1', size=10, kind='image'),
            AlbumFile('9', '新增.jpg', 's9', '/f/s9', size=99, kind='image')])
        status, data = self.request('/api/albums/abc/refresh', {})
        self.assertEqual(status, 200)
        self.assertEqual(data, {'album_id': 'abc', 'title': '改名相册',
                                'total': 2, 'added': 1, 'existing': 1})
        self.client.get_album.assert_called_with('https://bunkr.cr/a/abc')
        self.client.session.close.assert_called_once()
        self.assertEqual(self.q.calls, [('mutate', ())])
        self.assertEqual(self.store.get_album('abc').title, '改名相册')
        self.assertEqual(self.request('/api/albums/missing/refresh', {})[0], 404)

    def test_refresh_obeys_cooldown_and_busy_album(self):
        self.q.cooldown = 30
        status, data = self.request('/api/albums/abc/refresh', {})
        self.assertEqual(status, 429)
        self.assertEqual(data['retry_after'], 30)
        self.client.get_album.assert_not_called()
        self.q.cooldown = 0
        self.store.work = [WorkItem(1, 'abc', '1', 'download', 1)]
        status, data = self.request('/api/albums/abc/refresh', {})
        self.assertEqual(status, 409)
        self.assertIn('排队', data['error'])
        self.client.session.close.assert_called_once()

    def test_settings_prefers_runtime_lane_setting(self):
        self.q.data['lanes']['image']['setting'] = 5
        status, data = self.request('/api/settings')
        self.assertEqual(status, 200)
        self.assertEqual(data['image_concurrency'], 5)
        self.assertEqual(data['defaults']['image_concurrency'], 2)

    def test_settings_saving_an_unrelated_item_keeps_top_bar_concurrency(self):
        # The top bar changed image concurrency to 5 at runtime; config is synced
        # and the saved TOML still has the old value.
        self.q.data['lanes']['image']['setting'] = 5
        self.config.image_concurrency = 5
        config_file = Path(self.tmp.name) / 'runtime.toml'
        with patch('bunkrdl.web.config_path', return_value=config_file):
            status, data = self.request('/api/settings',
                                        {'settings': {'web_cooldown': 90}})
        self.assertEqual(status, 200)
        self.assertEqual(data['settings']['image_concurrency'], 5)
        self.assertEqual(self.config.image_concurrency, 5)
        self.assertNotIn(('concurrency', 'image', 2),
                         [call for call in self.q.calls if call[0] == 'concurrency'])

    def test_settings_can_be_read_and_saved(self):
        status, data = self.request('/api/settings')
        self.assertEqual(status, 200)
        for key in EDITABLE_CONFIG_KEYS:
            self.assertIn(key, data)
        self.assertEqual(set(data['defaults']), set(EDITABLE_CONFIG_KEYS))
        self.assertEqual(data['defaults']['image_concurrency'], 2)
        self.assertEqual(data['state_db'], self.config.state_db)
        self.assertTrue(data['config_path'].endswith('config.toml'))
        config_file = Path(self.tmp.name) / 'config.toml'
        with patch('bunkrdl.web.config_path', return_value=config_file):
            status, data = self.request('/api/settings',
                                        {'image_concurrency': 3, 'domains': ['bunkr.cr']})
            self.assertEqual(status, 200)
            self.assertEqual(data['message'], '已保存设置')
            self.assertEqual(data['settings']['image_concurrency'], 3)
            self.assertEqual(data['settings']['domains'], ['bunkr.cr'])
            self.assertEqual(data['settings']['config_path'], str(config_file))
        self.assertEqual((self.config.image_concurrency, self.config.domains), (3, ['bunkr.cr']))
        self.assertIn(('concurrency', 'image', 3), self.q.calls)
        self.assertNotIn('video', [call[1] for call in self.q.calls if call[0] == 'concurrency'])
        loaded = load_config(config_file)
        self.assertEqual((loaded.image_concurrency, loaded.domains), (3, ['bunkr.cr']))

    def test_settings_reject_invalid_values_without_writing(self):
        config_file = Path(self.tmp.name) / 'invalid.toml'
        with patch('bunkrdl.web.config_path', return_value=config_file):
            for body in ({'web_port': 70000}, {'image_concurrency': 0}, {'unknown_key': 1},
                         {'domains': []}, {'domains': 'bunkr.cr'}, {'api_url': 'ftp://x'},
                         {'download_root': '   '}):
                with self.subTest(body=body):
                    status, data = self.request('/api/settings', body)
                    self.assertEqual(status, 400)
                    self.assertIn('参数错误', data['error'])
            self.assertFalse(config_file.exists())
        self.assertEqual(self.config.image_concurrency, 2)
        self.assertNotIn('concurrency', [call[0] for call in self.q.calls])

    def test_settings_prefers_runtime_config_and_validates_before_applying(self):
        config_file = Path(self.tmp.name) / 'config.toml'
        self.q.apply_runtime_config = Mock()
        self.q.set_concurrency = Mock()
        updates = {'image_concurrency': 4, 'video_concurrency': 2,
                   'web_request_interval': 1.2, 'web_cooldown': 90}
        with patch('bunkrdl.web.config_path', return_value=config_file):
            invalid = dict(updates, video_concurrency=0)
            self.assertEqual(self.request('/api/settings', {'settings': invalid})[0], 400)
            self.q.apply_runtime_config.assert_not_called()
            self.assertFalse(config_file.exists())
            status, data = self.request('/api/settings', {'settings': updates})
        self.assertEqual(status, 200)
        self.q.apply_runtime_config.assert_called_once()
        self.q.set_concurrency.assert_not_called()
        applied = self.q.apply_runtime_config.call_args.args[0]
        loaded = load_config(config_file)
        for key, value in updates.items():
            self.assertEqual(data['settings'][key], value)
            for config in (applied, loaded, self.config):
                self.assertEqual(getattr(config, key), value)

    def test_settings_busy_keeps_saved_file_and_runtime(self):
        config_file = Path(self.tmp.name) / 'config.toml'
        original = 'image_concurrency = 2\n'
        config_file.write_text(original, encoding='utf-8')
        initial = self.q.snapshot()
        self.q.apply_runtime_config = Mock(side_effect=JobBusy('忙'))
        with patch('bunkrdl.web.config_path', return_value=config_file):
            self.assertEqual(self.request('/api/settings', {'image_concurrency': 4})[0], 409)
        # 新顺序先写 TOML：运行期应用失败也不回滚已持久化的设置。
        self.assertEqual(load_config(config_file).image_concurrency, 4)
        self.assertEqual(self.config.image_concurrency, 2)
        self.assertEqual(self.q.snapshot(), initial)

    def test_settings_write_failure_keeps_runtime_untouched(self):
        config_file = Path(self.tmp.name) / 'config.toml'
        self.q.apply_runtime_config = Mock()
        with (patch('bunkrdl.web.config_path', return_value=config_file),
              patch('bunkrdl.web.save_config_overrides', side_effect=OSError('写入失败'))):
            status, _ = self.request('/api/settings', {'image_concurrency': 5,
                                                       'web_request_interval': 1.2})
        self.assertEqual(status, 500)
        self.q.apply_runtime_config.assert_not_called()
        self.assertEqual(self.config.image_concurrency, 2)
        self.assertEqual(self.config.web_request_interval, 0.7)
        self.assertFalse(config_file.exists())

    def test_settings_saved_before_legacy_lane_update_fails(self):
        config_file = Path(self.tmp.name) / 'config.toml'
        set_concurrency = self.q.set_concurrency

        def set_lane(lane, value):
            if lane == 'video':
                raise JobBusy('忙')
            return set_concurrency(lane, value)

        self.q.set_concurrency = set_lane
        self.q.data['lanes']['image']['setting'] = 3
        with patch('bunkrdl.web.config_path', return_value=config_file):
            self.assertEqual(self.request('/api/settings', {'image_concurrency': 4,
                                                            'video_concurrency': 2})[0], 409)
        self.assertTrue(config_file.exists())
        loaded = load_config(config_file)
        self.assertEqual((loaded.image_concurrency, loaded.video_concurrency), (4, 2))
        self.assertEqual(self.config.image_concurrency, 2)
        self.assertEqual(self.q.data['lanes']['image']['setting'], 4)

    def test_shutdown_endpoint_pauses_and_stops_the_server(self):
        status, data = self.request('/api/server/shutdown', {})
        self.assertEqual(status, 200)
        self.assertIn('关闭本地服务', data['message'])
        self.thread.join(3)
        self.assertFalse(self.thread.is_alive())
        self.assertTrue(self.q.data['paused'])
        self.assertEqual(self.q.data['pause_kind'], 'user')

    def test_shutdown_releases_idle_connections_promptly(self):
        idle = socket.create_connection(('127.0.0.1', self.server.server_port), timeout=3)
        self.addCleanup(idle.close)
        status, data = self.request('/api/server/shutdown', {})
        self.assertEqual(status, 200)
        self.thread.join(3)
        started = time.monotonic()
        self.server.server_close()
        self.assertLess(time.monotonic() - started, 3, '关闭服务不应等待空闲连接超时')
        self.assertEqual(idle.recv(1), b'')

    def test_serve_opens_the_browser_only_when_asked(self):
        from bunkrdl import web as web_module
        fake = types.SimpleNamespace(server_port=6543, serve_forever=lambda: None,
                                     server_close=lambda: None)
        calls = []
        with patch.object(web_module, 'make_server', return_value=fake), \
                contextlib.redirect_stdout(io.StringIO()):
            web_module.serve(self.config, self.store, open_browser=True, opener=calls.append)
            self.assertEqual(calls, ['http://127.0.0.1:6543/'])
            web_module.serve(self.config, self.store)
            self.assertEqual(len(calls), 1)
            web_module.serve(self.config, self.store, open_browser=True,
                             opener=Mock(side_effect=RuntimeError('no browser')))

    def test_keepalive_and_idle_auto_shutdown(self):
        import http.client
        self.server.keepalive_ping = 0.05
        # 有活跃下载任务时，即使断开网页也不能误杀
        self.q.data['active'] = [{'album_id': 'a1', 'file_id': 'f1'}]
        self.server.start_idle_watchdog(idle_timeout=0.25, startup_grace=0.5, poll_interval=0.05)

        conn = http.client.HTTPConnection('127.0.0.1', self.server.server_port, timeout=3)
        conn.request('GET', '/api/keepalive')
        resp = conn.getresponse()
        self.assertEqual(resp.status, 200)
        self.assertTrue(resp.getheader('Content-Type', '').startswith('text/event-stream'))
        self.assertIn(b'connected', resp.readline())

        resp.close()
        conn.close()
        time.sleep(0.35)
        self.assertTrue(self.thread.is_alive())

        # 下载结束后超过空闲宽限期，服务自动退出
        self.q.data['active'] = []
        self.q.data['queued'] = 0
        self.thread.join(2)
        self.assertFalse(self.thread.is_alive())
        # 空闲看门狗退出前与“关闭服务”一样先暂停调度器。
        self.assertTrue(self.q.data['paused'])
        self.assertEqual(self.q.data['pause_kind'], 'user')


class PagedAlbumApiTests(unittest.TestCase):
    """真实 Store + 假调度器：服务端分页、筛选、排序与跨页批量操作。"""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.config = Config(state_db=str(Path(self.tmp.name)/'state.db'),
                             download_root=str(Path(self.tmp.name)/'dl'))
        self.store = Store(self.config.state_db)
        self.addCleanup(self.store.close)
        # FakeCoordinator.close 会记录一条 trace；真实 Store 没有这个属性。
        self.store.trace = []
        files = []
        for index in range(12):
            video = index % 3 == 2
            files.append(AlbumFile(f'f{index:02d}',
                                   f'{index:02d} 示例.{"mp4" if video else "jpg"}',
                                   f's{index}', f'/f/s{index}', size=100 * (index + 1),
                                   kind='video' if video else 'image'))
        self.store.upsert_album(Album('abc', '分页相册', 'https://bunkr.cr/a/abc', files))
        self.store.update_file('abc', 'f00', status='done')
        self.store.update_file('abc', 'f01', status='failed', last_error='连接超时')
        self.store.update_file('abc', 'f11', status='exported', link_url='https://cdn.example/f11',
                               link_expires=time.time() + 3600)
        self.flows = types.SimpleNamespace(
            album_dest=Mock(return_value='downloads/分页相册'), check_folder=Mock(),
            prescan_folder=Mock(return_value={}), pick_folder=Mock(return_value=None),
            open_folder=Mock(), hand_back=Mock(return_value=12))
        self.export = types.SimpleNamespace(download_url=Mock(return_value='https://cdn.example/x?n=1'))
        self.client = Mock()
        self.client_class = Mock(return_value=self.client)
        modules = {'bunkrdl.flows': self.flows, 'bunkrdl.export': self.export,
                   'bunkrdl.jobqueue': types.SimpleNamespace(Coordinator=FakeCoordinator),
                   'bunkrdl.resolver': types.SimpleNamespace(BunkrClient=self.client_class)}
        self.patcher = patch.dict(sys.modules, modules)
        self.patcher.start()
        self.addCleanup(self.patcher.stop)
        self.server = make_server(self.config, self.store, port=0)
        self.q = self.server.coordinator
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={'poll_interval': .01})
        self.thread.start()
        self.addCleanup(self.stop)

    def stop(self):
        self.server.shutdown()
        self.thread.join(2)
        self.server.server_close()

    def request(self, path, body=None):
        data = None if body is None else json.dumps(body).encode()
        req = Request(f'http://127.0.0.1:{self.server.server_port}'+path, data=data,
                      headers={'Content-Type': 'application/json'})
        try:
            response = urlopen(req, timeout=3)
        except HTTPError as exc:
            response = exc
        with response:
            return response.status, json.loads(response.read().decode('utf-8'))

    def album(self, query=''):
        status, data = self.request('/api/albums/abc' + query)
        self.assertEqual(status, 200, data)
        return data

    def test_paging_returns_one_page_with_album_totals(self):
        data = self.album('?page=2&page_size=5')
        self.assertEqual((data['total'], data['total_filtered'], data['page'],
                          data['page_size'], data['pages']), (12, 12, 2, 5, 3))
        self.assertEqual([f['file_id'] for f in data['files']],
                         ['f05', 'f06', 'f07', 'f08', 'f09'])
        self.assertEqual(data['counts']['pending'], 9)
        self.assertEqual(data['counts']['done'], 1)
        self.assertEqual(data['percent'], 8)
        data = self.album('?page=99&page_size=5')
        self.assertEqual((data['page'], [f['file_id'] for f in data['files']]),
                         (3, ['f10', 'f11']))
        self.assertEqual(self.album()['page_size'], 100)

    def test_detail_includes_kind_counts_and_error_summary(self):
        data = self.album()
        self.assertEqual(data['kind_counts'], {'image': 8, 'video': 4})
        self.assertEqual(data['error_summary'], [{'reason': '连接超时', 'count': 1}])
        # 英文错误在汇总里转成中文，并与同类中文错误合并计数。
        self.store.update_file('abc', 'f03', status='failed', last_error='HTTP 503')
        self.store.update_file('abc', 'f04', status='failed', last_error='HTTP 503')
        summary = self.album()['error_summary']
        self.assertEqual(summary[0], {'reason': '服务器繁忙（503）', 'count': 2})
        self.assertEqual(summary[1], {'reason': '连接超时', 'count': 1})
        # 筛选与搜索不影响全册的图片/视频计数。
        self.assertEqual(self.album('?q=' + quote('示例'))['kind_counts'],
                         {'image': 8, 'video': 4})

    def test_error_summary_merges_more_than_five_raw_reasons(self):
        for index in range(6):
            self.store.update_file('abc', f'f0{index}', status='failed',
                                   last_error=f'HTTP 503 endpoint {index}')
        summary = {row['reason']: row['count'] for row in self.album()['error_summary']}
        self.assertEqual(summary['服务器繁忙（503）'], 6)

    def test_filters_and_search_are_applied_server_side(self):
        data = self.album('?filter=video')
        self.assertEqual((data['total_filtered'], data['total']), (4, 12))
        self.assertEqual({f['kind'] for f in data['files']}, {'video'})
        self.assertEqual(self.album('?filter=unfinished')['total_filtered'], 11)
        self.assertEqual(self.album('?filter=exported')['total_filtered'], 1)
        self.assertEqual(self.album('?filter=done')['total_filtered'], 1)
        self.assertEqual(self.album('?q=' + quote('示例'))['total_filtered'], 12)
        self.assertEqual([f['file_id'] for f in self.album('?q=MP4')['files']],
                         ['f02', 'f05', 'f08', 'f11'])

    def test_sorting_uses_status_size_and_name(self):
        self.assertEqual([f['file_id'] for f in self.album('?sort=size&dir=1&page_size=3')['files']],
                         ['f00', 'f01', 'f02'])
        self.assertEqual([f['file_id'] for f in self.album('?sort=size&dir=-1&page_size=3')['files']],
                         ['f11', 'f10', 'f09'])
        names = [f['name'] for f in self.album('?sort=name')['files']]
        self.assertEqual(names, sorted(names, key=str.casefold))
        statuses = [f['status'] for f in self.album('?sort=status&page_size=12')['files']]
        self.assertEqual(statuses[:9], ['pending'] * 9)
        self.assertEqual(statuses[-1], 'done')

    def test_invalid_query_parameters_are_400(self):
        for query in ('?page=0', '?page=-1', '?page=x', '?page=', '?page=1&page=2',
                      '?page_size=0', '?page_size=501', '?page_size=x', '?page_size=',
                      '?filter=bad', '?sort=bad', '?sort=created', '?dir=0', '?dir=2', '?dir='):
            with self.subTest(query=query):
                status, data = self.request('/api/albums/abc' + query)
                self.assertEqual(status, 400)
                self.assertIn('参数错误', data['error'])

    def test_link_names_load_only_for_pages_with_exported_files(self):
        names = {record.file_id: record.name for record in self.store.list_files('abc')}
        with patch('bunkrdl.web.unique_names', return_value=names) as unique:
            data = self.album('?page=1&page_size=5')
            unique.assert_not_called()
            self.assertTrue(all(f['download_url'] is None for f in data['files']))
            data = self.album('?page=3&page_size=5')
            unique.assert_called_once()
            self.assertEqual([f['file_id'] for f in data['files'] if f['download_url']], ['f11'])
            self.assertEqual(self.export.download_url.call_count, 1)

    def test_export_names_cache_reused_and_invalidated(self):
        self.store.update_file('abc', 'f00', status='exported',
                               link_url='https://cdn.example/f00',
                               link_expires=time.time() + 3600)
        names = {record.file_id: record.name for record in self.store.list_files('abc')}
        with patch('bunkrdl.web.unique_names', return_value=names) as unique:
            self.album('?page=1&page_size=5')
            self.album('?page=3&page_size=5')
            self.album('?page=1&page_size=5')
            unique.assert_called_once()
        # 外部连接提交的改名通过 PRAGMA data_version 触发失效。
        other = Store(self.config.state_db)
        try:
            other.update_file('abc', 'f11', name='外来改名.mp4')
        finally:
            other.close()
        with patch('bunkrdl.web.unique_names', return_value=names) as unique:
            self.album('?page=3&page_size=5')
            unique.assert_called_once()
        # 同进程刷新相册后显式失效，不依赖 data_version 变化。
        files = [AlbumFile(record.file_id, record.name, record.slug, record.page_url,
                           size=record.size, kind=record.kind)
                 for record in self.store.list_files('abc')]
        files.append(AlbumFile('f12', '新增.jpg', 's12', '/f/s12', size=1200, kind='image'))
        self.client.get_album.return_value = Album(
            'abc', '分页相册', 'https://bunkr.cr/a/abc', files)
        self.store.work = []
        self.assertEqual(self.request('/api/albums/abc/refresh', {})[0], 200)
        with patch('bunkrdl.web.unique_names', return_value=names) as unique:
            self.album('?page=3&page_size=5')
            unique.assert_called_once()

    def test_export_names_reuse_coordinator_cache_when_version_matches(self):
        with self.store._lock:
            version = self.store._db.execute('PRAGMA data_version').fetchone()[0]
        names = {record.file_id: record.name for record in self.store.list_files('abc')}
        self.q._names_data_version = version
        self.q._names_by_album = {'abc': names}
        with patch('bunkrdl.web.unique_names') as unique:
            data = self.album('?page=3&page_size=5')
            unique.assert_not_called()
        self.assertEqual([f['file_id'] for f in data['files'] if f['download_url']], ['f11'])
        self.assertIs(self.export.download_url.call_args.args[2], names)

    def test_export_names_does_not_cache_a_scan_racing_an_invalidation(self):
        files = [AlbumFile(record.file_id, record.name, record.slug, record.page_url,
                           size=record.size, kind=record.kind)
                 for record in self.store.list_files('abc')]
        self.client.get_album.return_value = Album(
            'abc', '分页相册', 'https://bunkr.cr/a/abc', files)
        # FakeCoordinator.ensure_album_idle reads this fake attribute.
        self.store.work = []
        names = {record.file_id: record.name for record in files}
        calls = []

        def scan(records):
            calls.append(1)
            if len(calls) == 1:
                # Same-process refresh: invalidates the cache without changing
                # this connection's PRAGMA data_version.
                status, _ = self.request('/api/albums/abc/refresh', {})
                self.assertEqual(status, 200)
            return names

        with patch('bunkrdl.web.unique_names', side_effect=scan):
            self.album('?page=3&page_size=5')
            self.album('?page=3&page_size=5')
        self.assertEqual(len(calls), 2, '失效后不得把并发扫描的旧文件名写回缓存')

    def test_failed_reason_query_accepts_long_error_text(self):
        reason = 'x' * 1000
        status, data = self.request('/api/albums/abc?filter=failed&reason=' + quote(reason))
        self.assertEqual(status, 200)
        self.assertEqual(data['files'], [])
        status, data = self.request('/api/albums/abc?filter=failed&reason=' + quote(reason + 'x'))
        self.assertEqual(status, 400)
        self.assertIn('reason', data['error'])

    def test_select_matching_failed_reason_filters_by_translated_text(self):
        self.store.update_file('abc', 'f02', status='failed', last_error='连接超时')
        self.store.update_file('abc', 'f05', status='failed', last_error='HTTP 503')
        status, data = self.request(
            '/api/albums/abc/skip',
            {'select_matching': {'filter': 'failed', 'reason': '连接超时'}})
        self.assertEqual((status, data['updated']), (200, 2))
        statuses = {record.file_id: record.status for record in self.store.list_files('abc')}
        self.assertEqual((statuses['f01'], statuses['f02']), ('skipped', 'skipped'))
        self.assertEqual(statuses['f05'], 'failed')

    def test_select_matching_skip_covers_every_page_and_skips_busy_files(self):
        self.store.add_work_items([('abc', 'f00', 'download', 'image'),
                                   ('abc', 'f01', 'download', 'image')])
        self.q.data['active'] = [{'album_id': 'abc', 'file_id': 'f02', 'action': 'download'}]
        status, data = self.request('/api/albums/abc/skip',
                                    {'select_matching': {'filter': 'all', 'q': ''}})
        self.assertEqual((status, data['updated']), (200, 9))
        untouched = {record.file_id: record.status for record in self.store.list_files('abc')
                     if record.file_id in ('f00', 'f01', 'f02')}
        self.assertEqual(untouched, {'f00': 'done', 'f01': 'failed', 'f02': 'pending'})
        skipped = [record.file_id for record in self.store.list_files('abc', status='skipped')]
        self.assertEqual(len(skipped), 9)
        self.assertEqual(len(self.store.list_work_items()), 2)

    def test_select_matching_cancel_queue_only_cancels_queued_work(self):
        self.store.add_work_items([('abc', 'f00', 'download', 'image'),
                                   ('abc', 'f01', 'link', 'image')])
        self.q.cancel_queued.reset_mock()
        self.q.cancel_queued.return_value = 2
        status, data = self.request('/api/albums/abc/cancel-queue',
                                    {'select_matching': {'filter': 'all'}})
        self.assertEqual((status, data['cancelled']), (200, 2))
        self.q.cancel_queued.assert_called_with('abc', ['f00', 'f01'])
        self.store.delete_work_items([item.work_id for item in self.store.list_work_items()])
        self.q.cancel_queued.reset_mock()
        status, data = self.request('/api/albums/abc/cancel-queue',
                                    {'select_matching': {'filter': 'all'}})
        self.assertEqual((status, data['cancelled']), (200, 0))
        self.assertIn('没有排队中', data['message'])
        self.q.cancel_queued.assert_not_called()

    def test_select_matching_enqueue_and_delete_forward_ids(self):
        self.q.enqueue.reset_mock()
        status, _ = self.request('/api/albums/abc/enqueue',
                                 {'select_matching': {'filter': 'video'}, 'action': 'download'})
        self.assertEqual(status, 200)
        self.q.enqueue.assert_called_with('abc', ['f02', 'f05', 'f08', 'f11'], 'download')
        self.store.add_work_items([('abc', 'f05', 'download', 'video')])
        self.q.purge_files.reset_mock()
        self.q.purge_files.return_value = 11
        status, data = self.request('/api/albums/abc/files/delete',
                                    {'select_matching': {'filter': 'all'}})
        self.assertEqual((status, data['deleted']), (200, 11))
        expected = [f'f{index:02d}' for index in range(12) if index != 5]
        self.q.purge_files.assert_called_with('abc', file_ids=expected)

    def test_select_matching_mark_done_requires_a_local_file(self):
        target = Path(self.tmp.name) / '已下载.jpg'
        target.write_bytes(b'confirmed')
        self.store.update_file('abc', 'f04', local_path=str(target))
        status, data = self.request('/api/albums/abc/mark-done',
                                    {'select_matching': {'filter': 'all'}})
        self.assertEqual((status, data['updated']), (200, 1))
        self.assertEqual(self.store.get_file('abc', 'f04').status, 'done')


class RealCoordinatorWebTests(unittest.TestCase):
    """Web mutations against the real scheduler, not the fake coordinator."""
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.config = Config(state_db=str(Path(self.tmp.name)/'state.db'),
                             image_concurrency=1, video_concurrency=1,
                             image_gap=0, video_gap_min=0, video_gap_max=0,
                             web_request_interval=0)
        self.store = Store(self.config.state_db)
        self.addCleanup(self.store.close)
        self.started = threading.Event()

        def download_once(ctx, album_id, file_id):
            self.started.set()
            ctx.stop_event.wait(5)
            return ItemResult(INTERRUPTED)

        def generate_link_once(ctx, album_id, file_id):
            return ItemResult(INTERRUPTED)

        self.flows = types.SimpleNamespace(
            album_dest=Mock(return_value='downloads/album'),
            download_once=download_once, generate_link_once=generate_link_once,
            check_folder=Mock(), prescan_folder=Mock(return_value={}),
            pick_folder=Mock(return_value=None), open_folder=Mock())
        self.export = types.SimpleNamespace(generate_link_once=generate_link_once)
        self.client = Mock()
        self.client_class = Mock(return_value=self.client)
        modules = {
            'bunkrdl.flows': self.flows, 'bunkrdl.export': self.export,
            'bunkrdl.resolver': types.SimpleNamespace(BunkrClient=self.client_class)}
        self.patcher = patch.dict(sys.modules, modules)
        self.patcher.start()
        self.addCleanup(self.patcher.stop)
        # `from . import flows` reads the package attribute, which other test
        # modules may already have bound to the real module.
        for full_name, module in modules.items():
            patcher = patch.object(bunkrdl, full_name.rsplit('.', 1)[-1], module, create=True)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.server = make_server(self.config, self.store, port=0)
        self.q = self.server.coordinator
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={'poll_interval': .01})
        self.thread.start()
        self.addCleanup(self.stop)

    def stop(self):
        self.server.shutdown()
        self.thread.join(2)
        self.server.server_close()

    def request(self, path, body=None):
        req = Request(f'http://127.0.0.1:{self.server.server_port}'+path,
                      data=json.dumps(body).encode(),
                      headers={'Content-Type': 'application/json'})
        try:
            response = urlopen(req, timeout=3)
        except HTTPError as exc:
            response = exc
        with response:
            return response.status, json.loads(response.read().decode('utf-8'))

    def wait_snapshot(self, predicate):
        deadline = time.time() + 3
        while time.time() < deadline:
            snapshot = self.q.snapshot()
            if predicate(snapshot):
                return snapshot
            time.sleep(.01)
        self.fail(self.q.snapshot())

    def test_dismiss_pause_endpoint_keeps_queued_work_paused(self):
        self.store.upsert_album(Album('abc', '相册', 'https://bunkr.cr/a/abc',
                                      [AlbumFile('1', '一.jpg', 's1', '/f/s1', size=10, kind='image')]))
        self.assertEqual(self.request('/api/queue/pause', {})[0], 200)
        self.assertEqual(self.request('/api/albums/abc/enqueue',
                                      {'file_ids': ['1'], 'action': 'download'})[0], 200)
        with self.q._wake:
            self.q._paused, self.q._pause_kind = True, 'failures'
            self.q._pause_reason = '连续失败'
        status, data = self.request('/api/queue/dismiss-pause', {})
        self.assertEqual(status, 200)
        self.assertTrue(data['state']['paused'])
        self.assertEqual(self.q.snapshot()['queued'], 1)
        self.q.cancel_album('abc')
        data = self.request('/api/queue/dismiss-pause', {})[1]
        self.assertFalse(data['state']['paused'])

    def test_add_challenge_pauses_real_scheduler(self):
        self.store.upsert_album(Album('abc', '相册', 'https://bunkr.cr/a/abc',
                                      [AlbumFile('1', '一.jpg', 's1', '/f/s1', size=10, kind='image')]))
        status, _ = self.request('/api/albums/abc/enqueue', {'file_ids': ['1'], 'action': 'download'})
        self.assertEqual(status, 200)
        self.assertTrue(self.started.wait(2))
        self.assertTrue(self.q.snapshot()['active'])
        self.client.get_album.side_effect = ChallengeRequired('challenge required')
        status, data = self.request('/api/albums', {'url': 'https://bunkr.cr/a/new'})
        self.assertEqual(status, 502)
        self.assertIn('人机验证', data['error'])
        snapshot = self.wait_snapshot(lambda s: s['paused'])
        self.assertEqual(snapshot['pause_kind'], 'challenge')
        self.assertIn('人机验证', snapshot['pause_reason'])
        self.client.session.close.assert_called_once()

    def test_add_rate_limit_cools_the_shared_gate_and_stops_resending(self):
        self.client.get_album.side_effect = RateLimited('HTTP 429', retry_after=45)
        status, data = self.request('/api/albums', {'url': 'https://bunkr.cr/a/new'})
        self.assertEqual(status, 429)
        self.assertRegex(data['error'], r'建议等待 \d+ 秒')
        self.assertGreaterEqual(data['retry_after'], 60)
        # The same IP-wide gate as the file lanes, so both lanes stop dispatching.
        self.assertEqual(self.q.snapshot()['lanes']['image']['effective'], 0)
        self.assertEqual(self.q.snapshot()['lanes']['video']['effective'], 0)
        self.assertEqual(self.store.get_meta('web:ratelimit:streak'), '1')
        self.assertGreater(self.q.cooldown_remaining(), 0)
        self.assertFalse(self.q.snapshot()['paused'])
        self.client.session.close.assert_called_once()
        # A second click inside the cooldown sends no request at all.
        self.client.get_album.reset_mock()
        self.client_class.reset_mock()
        status, data = self.request('/api/albums', {'url': 'https://bunkr.cr/a/other'})
        self.assertEqual(status, 429)
        self.assertRegex(data['error'], r'建议等待 \d+ 秒')
        self.client.get_album.assert_not_called()
        self.client_class.assert_not_called()
        for word in ('迅雷链接', '导出', '回补', '模式 A', '模式 B'):
            self.assertNotIn(word, data['error'])

    def test_readding_album_with_queued_work_is_409_and_keeps_records(self):
        self.store.upsert_album(Album('abc', '原相册', 'https://bunkr.cr/a/abc',
                                      [AlbumFile('1', '原名.jpg', 's1', '/f/s1', size=10, kind='image')]))
        self.assertEqual(self.request('/api/queue/pause', {})[0], 200)
        status, _ = self.request('/api/albums/abc/enqueue', {'file_ids': ['1'], 'action': 'download'})
        self.assertEqual(status, 200)
        self.assertEqual(self.q.snapshot()['queued_by_album'], {'abc': 1})
        self.client.get_album.return_value = Album('abc', '改名相册', 'https://bunkr.cr/a/abc',
                                                   [AlbumFile('1', '改名.mp4', 's1', '/f/s1', size=99, kind='video')])
        status, data = self.request('/api/albums', {'url': 'https://bunkr.cr/a/abc'})
        self.assertEqual(status, 409)
        self.assertIn('排队', data['error'])
        album = self.store.get_album('abc')
        self.assertEqual(album.title, '原相册')
        record = self.store.list_files('abc')[0]
        self.assertEqual((record.name, record.size, record.kind), ('原名.jpg', 10, 'image'))
        self.assertEqual(len(self.store.list_work_items()), 1)
        self.client.session.close.assert_called_once()


class PurgeRealStoreTests(unittest.TestCase):
    """清除记录：真实 Store 与调度器，假解析；磁盘上已下载的文件不动。"""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        from bunkrdl import flows as real_flows
        self.config = Config(state_db=str(self.root / 'state.db'),
                             download_root=str(self.root / 'dl'),
                             image_concurrency=1, video_concurrency=1, image_gap=0,
                             video_gap_min=0, video_gap_max=0, web_request_interval=0)
        self.store = Store(self.config.state_db)
        self.addCleanup(self.store.close)
        self.album = Album('demo', '测试相册', 'https://bunkr.cr/a/demo', [
            AlbumFile('1', '一.jpg', 's1', '/f/s1', size=11, kind='image'),
            AlbumFile('2', '二.mp4', 's2', '/f/s2', size=12, kind='video')])
        self.client = Mock()
        self.client.get_album.return_value = self.album
        self.client_class = Mock(return_value=self.client)

        def interrupted(ctx, album_id, file_id):
            return ItemResult(INTERRUPTED)

        self.modules = {
            'bunkrdl.flows': types.SimpleNamespace(
                album_dest=real_flows.album_dest, download_once=interrupted,
                check_folder=real_flows.check_folder, pick_folder=Mock(return_value=None),
                open_folder=Mock()),
            'bunkrdl.export': types.SimpleNamespace(generate_link_once=interrupted,
                                                    download_url=Mock(return_value=None)),
            'bunkrdl.resolver': types.SimpleNamespace(BunkrClient=self.client_class)}
        patcher = patch.dict(sys.modules, self.modules)
        patcher.start()
        self.addCleanup(patcher.stop)
        # `from . import flows` reads the package attribute, which another test
        # module may already have bound to the real module.
        for full_name, module in self.modules.items():
            attribute = patch.object(bunkrdl, full_name.rsplit('.', 1)[-1], module, create=True)
            attribute.start()
            self.addCleanup(attribute.stop)
        self.server = make_server(self.config, self.store, port=0)
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={'poll_interval': .01})
        self.thread.start()
        self.addCleanup(self.stop)

    def stop(self):
        self.server.shutdown()
        self.thread.join(2)
        self.server.server_close()

    def call(self, path, body=None):
        req = Request(f'http://127.0.0.1:{self.server.server_port}' + path, method='GET' if body is None else 'POST',
                      data=None if body is None else json.dumps(body).encode(),
                      headers={'Content-Type': 'application/json'})
        try:
            response = urlopen(req, timeout=3)
        except HTTPError as exc:
            response = exc
        with response:
            return response.status, json.loads(response.read().decode('utf-8'))

    def test_purge_then_readd_same_album_is_a_clean_album_and_keeps_disk_files(self):
        self.assertEqual(self.call('/api/albums', {'url': 'https://bunkr.cr/a/demo'})[0], 200)
        self.assertEqual(Path(self.store.get_album_dest('demo')).name, '测试相册 [demo]')
        # A file the user already has; the purge must never touch it.
        legacy = self.root / 'dl' / '测试相册'
        legacy.mkdir(parents=True)
        downloaded = legacy / '一.jpg'
        downloaded.write_bytes(b'already-downloaded')
        self.store.update_file('demo', '1', status='done', local_path=str(downloaded))
        self.store.set_meta('web:demo:last_action:1', 'download')
        self.store.set_meta('web:demo:folder', 'external')
        self.assertEqual(self.call('/api/albums/demo')[1]['counts']['done'], 1)
        # Queued work blocks the purge: 409 with the Chinese hint, nothing deleted.
        self.assertEqual(self.call('/api/queue/pause', {})[0], 200)
        self.assertEqual(self.call('/api/albums/demo/enqueue',
                                   {'file_ids': ['2'], 'action': 'download'})[0], 200)
        status, data = self.call('/api/albums/demo/purge', {})
        self.assertEqual(status, 409)
        self.assertIn('还有文件在排队或处理，请先取消排队或暂停后再清除', data['error'])
        self.assertIsNotNone(self.store.get_album('demo'))
        self.assertEqual(self.call('/api/albums/demo/cancel-queue', {'file_ids': ['2']})[0], 200)
        status, data = self.call('/api/albums/demo/purge', {})
        self.assertEqual((status, data['deleted']), (200, 2))
        # Records, per-album meta and the sidebar entry are gone; the file stays.
        self.assertIsNone(self.store.get_album('demo'))
        self.assertIsNone(self.store.get_meta('web:demo:folder'))
        self.assertIsNone(self.store.get_meta('web:demo:last_action:1'))
        self.assertEqual(self.store.list_work_items(), [])
        self.assertEqual(downloaded.read_bytes(), b'already-downloaded')
        self.assertEqual(self.call('/api/state')[1]['albums'], [])
        self.assertEqual(self.call('/api/albums/demo')[0], 404)
        # Re-adding the same album behaves like a brand-new album.
        self.assertEqual(self.call('/api/albums', {'url': 'https://bunkr.cr/a/demo'})[0], 200)
        detail = self.call('/api/albums/demo')[1]
        self.assertEqual(detail['total'], 2)
        self.assertEqual(detail['counts']['done'], 0)
        self.assertEqual({f['status'] for f in detail['files']}, {'pending'})
        self.assertEqual(detail['folder'], '')
        # No record history is left, so the destination is decided from scratch:
        # the legacy folder is no longer bound by a done record.
        self.assertEqual(Path(self.store.get_album_dest('demo')).name, '测试相册 [demo]')
        self.assertEqual(downloaded.read_bytes(), b'already-downloaded')


if __name__ == '__main__':
    unittest.main()
