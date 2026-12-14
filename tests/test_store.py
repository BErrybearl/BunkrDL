import os
import tempfile

# Keep the request log and the default state db out of the real home.
os.environ["BUNKRDL_HOME"] = os.path.join(tempfile.gettempdir(), f"bunkrdl-tests-{os.getpid()}")

import sqlite3
from contextlib import closing
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from bunkrdl.models import Album, AlbumFile, FileRecord, STATUSES
from bunkrdl.store import Store


class StoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / 'nested' / 'state.db'
        self.store = Store(self.path)
        self.album = Album('a', '相册', 'https://example/a/a', [
            AlbumFile('1', '视频.mp4', 'slug', 'https://example/f/slug',
                      size=6, kind='video', uploaded='today'),
            AlbumFile('2', '图.jpg', 'two', 'https://example/f/two', kind='image'),
        ])
        self.store.upsert_album(self.album)

    def tearDown(self):
        self.store.close()
        self.tmp.cleanup()

    def test_roundtrip_filters_and_summaries(self):
        self.assertEqual(self.store.get_album('a'), self.album)
        self.assertIsNone(self.store.get_album('absent'))
        self.assertIsInstance(self.store.list_files('a')[0], FileRecord)
        self.assertEqual(len(self.store.list_files('a', status='pending', kinds=('video',))), 1)
        self.assertEqual(self.store.list_files('a', kinds=[]), [])
        self.assertEqual(self.store.list_files('a', status=[]), [])
        summary = self.store.list_albums()[0]
        self.assertEqual(summary.counts['pending'], 2)
        self.assertEqual(summary.counts['done'], 0)
        self.assertIsNotNone(summary.added_at)

    def test_sqlite_pragmas_and_indexes(self):
        db = self.store._db
        pragmas = {'journal_mode': 'wal', 'synchronous': 1, 'temp_store': 2, 'busy_timeout': 5000}
        for name, expected in pragmas.items():
            self.assertEqual(db.execute(f'PRAGMA {name}').fetchone()[0], expected)
        for name, columns in {
            'idx_files_album_status': ['album_id', 'status'],
            'idx_files_album_kind': ['album_id', 'kind'],
        }.items():
            self.assertEqual([row['name'] for row in db.execute(f'PRAGMA index_info({name})')], columns)
        self.assertEqual(db.execute('PRAGMA user_version').fetchone()[0], 2)
        self.assertEqual(db.execute(
            "SELECT name FROM sqlite_master WHERE type='index' AND name='idx_files_local_path'"
        ).fetchall(), [])
        with closing(Store(':memory:')) as memory:
            self.assertEqual(memory._db.execute('PRAGMA journal_mode').fetchone()[0], 'memory')

    def test_single_file_and_album_counts(self):
        self.store.upsert_album(Album('b', '另一册', 'url', [AlbumFile('1', '另一文件', 's', 'url')]))
        self.store.update_file('a', '1', status='exported')
        self.assertEqual(self.store.get_file('a', '1'), self.store.list_files('a')[0])
        self.assertEqual(self.store.get_file('b', '1').name, '另一文件')
        self.assertIsNone(self.store.get_file('b', '2'))
        self.assertEqual(self.store.album_counts('a'), {**dict.fromkeys(STATUSES, 0), 'pending': 1, 'exported': 1})
        self.assertEqual(self.store.album_counts('missing'), dict.fromkeys(STATUSES, 0))

    def test_file_name_map_returns_raw_names_in_album_order(self):
        self.assertEqual(self.store.file_name_map('a'), {'1': '视频.mp4', '2': '图.jpg'})
        self.assertEqual(self.store.file_name_map('missing'), {})

    def test_close_optimizes_and_still_closes_if_optimize_fails(self):
        store = Store(':memory:')
        statements = []

        class FakeDb:
            def execute(self, statement):
                statements.append(statement)
                if statement == 'PRAGMA optimize':
                    raise sqlite3.OperationalError('busy')

            def close(self):
                statements.append('close')

        store._db = FakeDb()
        store.close()
        self.assertEqual(statements, ['PRAGMA optimize', 'close'])
        store.close()
        self.assertEqual(statements, ['PRAGMA optimize', 'close'])

    def test_album_kind_counts_and_error_summary(self):
        self.store.upsert_album(Album('k', '分类', 'url', [
            AlbumFile('1', 'a.jpg', 's', 'url', kind='image'),
            AlbumFile('2', 'b.mp4', 's', 'url', kind='video'),
            AlbumFile('3', 'c.bin', 's', 'url', kind='other'),
            AlbumFile('4', 'd.jpg', 's', 'url', kind='image')]))
        self.assertEqual(self.store.album_kind_counts('k'), {'image': 3, 'video': 1})
        self.assertEqual(self.store.album_kind_counts('missing'), {'image': 0, 'video': 0})
        for file_id, error in (('1', 'HTTP 503'), ('2', 'HTTP 503'), ('3', '连接超时')):
            self.store.update_file('k', file_id, status='failed', last_error=error)
        # 未失败、或失败但无错误文本的记录不计入汇总。
        self.store.update_file('k', '4', status='pending', last_error='旧错误')
        self.assertEqual(self.store.album_error_summary('k'),
                         [{'reason': 'HTTP 503', 'count': 2}, {'reason': '连接超时', 'count': 1}])
        self.assertEqual(self.store.album_error_summary('k', limit=1),
                         [{'reason': 'HTTP 503', 'count': 2}])
        self.store.update_file('k', '3', last_error='')
        self.assertEqual(self.store.album_error_summary('k'), [{'reason': 'HTTP 503', 'count': 2}])
        self.assertEqual(self.store.album_error_summary('missing'), [])

    def test_large_album_sql_filters_and_pagination(self):
        states = ('pending', 'downloading', 'failed', 'exported', 'done', 'skipped')
        files = [AlbumFile(str(i), f'File-{i % 31:02}.bin', 's', 'url',
                           kind=('video', 'image', 'other')[(i // 6) % 3],
                           size=i % 17 if i % 5 else None) for i in range(5007)]
        self.store.upsert_album(Album('large', '大相册', 'url', files))
        self.store.update_files(('large', file.file_id, {'status': states[i % 6]})
                                for i, file in enumerate(files))
        with patch.object(self.store, 'list_files', side_effect=AssertionError('unexpected album scan')):
            self.assertEqual(self.store.query_files('large')['total_filtered'], len(files))
            clamped = self.store.query_files('large', page=999, page_size=900)
            self.assertEqual((clamped['page'], clamped['page_size'], clamped['pages']), (11, 500, 11))
            self.assertEqual([r.file_id for r in clamped['items']], [f.file_id for f in files[5000:]])
            first = self.store.query_files('large', page=0, page_size=0)
            self.assertEqual((first['page'], first['page_size'], first['items'][0].file_id), (1, 1, '0'))

            for filter_by, match in {
                'all': lambda file, status: True,
                'image': lambda file, status: file.kind != 'video',
                'video': lambda file, status: file.kind == 'video',
                'unfinished': lambda file, status: status not in ('done', 'skipped'),
                **{state: lambda file, status, state=state: status == state for state in states[2:]},
            }.items():
                with self.subTest(filter_by=filter_by):
                    expected = [f.file_id for i, f in enumerate(files)
                                if match(f, states[i % 6]) and 'file-0' in f.name.lower()]
                    rows = self.store.query_files('large', filter_by=filter_by, search='fILE-0')
                    self.assertEqual(rows['total_filtered'], len(expected))
                    self.assertEqual([r.file_id for r in rows['items']], expected[:100])
                    self.assertEqual(self.store.query_file_ids('large', filter_by=filter_by, search='fILE-0'),
                                     expected)

            for sort_by, key in {
                'size': lambda file: file.size or 0,
                'status': lambda file: int(file.file_id) % 6,
                'name': lambda file: file.name.lower(),
            }.items():
                for direction in (1, -1):
                    with self.subTest(sort_by=sort_by, direction=direction):
                        by_name = sorted(files, key=lambda file: file.name.lower())
                        ordered = sorted(by_name, key=key, reverse=direction == -1)
                        page = self.store.query_files('large', sort_by=sort_by, sort_dir=direction,
                                                      page=2, page_size=87)
                        self.assertEqual([r.file_id for r in page['items']],
                                         [f.file_id for f in ordered[87:174]])

    def test_literal_search_and_invalid_query_options(self):
        files = [AlbumFile('hit', 'Straße_%\\.txt', 's', 'url'),
                 AlbumFile('other', 'STRASSEab.txt', 's', 'url')]
        self.store.upsert_album(Album('literal', '字面匹配', 'url', files))
        for search in ('_', '%', '\\', 'STRASSE_%\\'):
            with self.subTest(search=search):
                page = self.store.query_files('literal', search=search)
                self.assertEqual([r.file_id for r in page['items']], ['hit'])
                self.assertEqual(self.store.query_file_ids('literal', search=search), ['hit'])
        injected = "' OR 1=1 --"
        self.assertEqual(self.store.query_files('literal', search=injected, page=3),
                         {'items': [], 'total_filtered': 0, 'page': 1, 'page_size': 100, 'pages': 1})
        self.assertEqual(self.store.query_file_ids('literal', search=injected), [])
        for query in (self.store.query_files, self.store.query_file_ids):
            with self.assertRaises(ValueError):
                query('a', filter_by=injected)
        with self.assertRaises(ValueError):
            self.store.query_files('a', sort_by=injected)
        with self.assertRaises(ValueError):
            self.store.query_files('a', sort_dir=0)

    def test_claims_normalize_paths_and_use_index(self):
        path = self.path.parent / 'Straße' / '电影.MP4'
        self.store.update_file('a', '1', local_path=str(path))
        self.store.set_album_hidden('a', True)
        self.store.upsert_album(Album('b', '另一册', 'url', [AlbumFile('1', '同名', 's', 'url')]))
        candidate = path.as_posix().upper()
        statements = []
        self.store._db.set_trace_callback(statements.append)
        try:
            self.assertTrue(self.store.is_local_path_claimed(candidate, exclude=('b', '1')))
            self.assertFalse(self.store.is_local_path_claimed(candidate, exclude=('a', '1')))
        finally:
            self.store._db.set_trace_callback(None)
        for statement in statements:
            plan = [row['detail'] for row in self.store._db.execute('EXPLAIN QUERY PLAN ' + statement)]
            self.assertFalse(any('SCAN files' in detail for detail in plan), plan)
            self.assertEqual(sum('SEARCH files USING INDEX idx_files_local_path_key' in detail
                                 for detail in plan), 2, plan)

        relative = 'legacy/./电影.MP4'
        self.store.update_file('b', '1', local_path=relative)
        self.assertTrue(self.store.is_local_path_claimed(str(Path(relative).absolute()).upper()))
        self.store.update_file('b', '1', local_path=None)
        self.assertFalse(self.store.is_local_path_claimed(relative))

    def test_path_key_migration_and_legacy_writes(self):
        first = self.path.parent / 'First.bin'
        replacement = first.with_name('Second.bin')
        self.store.close()
        with closing(sqlite3.connect(self.path)) as db:
            with db:
                db.execute('DROP TRIGGER invalidate_file_path_key')
                db.execute('DROP INDEX idx_files_local_path_key')
                db.execute('ALTER TABLE files DROP COLUMN local_path_key')
                db.execute("UPDATE files SET local_path=? WHERE album_id='a' AND file_id='1'", (str(first),))
        self.store = Store(self.path)
        self.assertTrue(self.store.is_local_path_claimed(str(first)))
        with closing(sqlite3.connect(self.path)) as db:
            with db:
                db.execute("UPDATE files SET local_path=? WHERE album_id='a' AND file_id='1'", (str(replacement),))
        self.assertFalse(self.store.is_local_path_claimed(str(first)))
        self.assertTrue(self.store.is_local_path_claimed(str(replacement).upper()))

    def test_upsert_album_diff_counts_and_preserves_existing_state(self):
        self.store.update_file('a', '1', status='done', attempts=3, local_path='saved')
        self.store.set_album_hidden('a', True)
        self.store.set_album_dest('a', 'target')
        before = self.store.get_file('a', '1')
        self.album.files[0].name = '更新.mp4'
        self.album.files.append(AlbumFile('3', '新增.txt', 's', 'url'))
        self.assertEqual(self.store.upsert_album_diff(self.album), {'total': 3, 'added': 1, 'existing': 2})
        self.assertEqual(self.store.upsert_album_diff(self.album), {'total': 3, 'added': 0, 'existing': 3})
        after = self.store.get_file('a', '1')
        self.assertEqual((after.name, after.status, after.attempts, after.local_path, after.updated_at),
                         ('更新.mp4', 'done', 3, 'saved', before.updated_at))
        self.assertEqual(self.store.get_album_dest('a'), 'target')
        self.assertEqual(len(self.store.list_albums()), 1)
        invalid = Album('invalid', '无效', 'url', [AlbumFile('1', '正常', 's', 'url'),
                                                  AlbumFile('2', None, 's', 'url')])
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.upsert_album_diff(invalid)
        self.assertIsNone(self.store.get_album('invalid'))
        self.assertIsNone(self.store.get_file('invalid', '1'))

    def test_old_database_migration_preserves_records(self):
        self.store.update_file('a', '1', status='done', attempts=4, local_path='old/file')
        self.store.set_meta('cooldown_until', 123)
        self.store.close()
        with closing(sqlite3.connect(self.path)) as db:
            db.executescript('''
                ALTER TABLE albums RENAME TO old_albums;
                CREATE TABLE albums (album_id TEXT PRIMARY KEY, title TEXT NOT NULL,
                    url TEXT NOT NULL, added_at REAL NOT NULL);
                INSERT INTO albums SELECT album_id, title, url, added_at FROM old_albums;
                DROP TABLE old_albums;
                DROP TABLE work_items;
            ''')
        self.store = Store(self.path)
        row = self.store.list_files('a')[0]
        self.assertEqual((row.status, row.attempts, row.local_path), ('done', 4, 'old/file'))
        self.assertEqual(self.store.get_meta('cooldown_until'), '123')
        self.assertEqual(self.store.get_album('a'), self.album)
        self.assertIsNone(self.store.get_album_dest('a'))
        self.assertEqual(self.store.list_work_items(), [])

    def test_schema_v1_migrates_last_action_out_of_meta(self):
        self.store.close()
        with closing(sqlite3.connect(self.path)) as db:
            with db:
                db.execute('ALTER TABLE files DROP COLUMN last_action')
                db.execute("INSERT INTO meta VALUES ('web:a:last_action:1','link')")
                db.execute("INSERT INTO meta VALUES ('web:a:last_action:2','download')")
                db.execute('CREATE INDEX IF NOT EXISTS idx_files_local_path ON files(local_path)')
                db.execute('PRAGMA user_version=0')
        self.store = Store(self.path)
        self.assertEqual(self.store._db.execute('PRAGMA user_version').fetchone()[0], 2)
        self.assertEqual(self.store._db.execute(
            "SELECT name FROM sqlite_master WHERE type='index' AND name='idx_files_local_path'"
        ).fetchall(), [])
        self.assertEqual(self.store.get_file('a', '1').last_action, 'link')
        self.assertEqual(self.store.get_file('a', '2').last_action, 'download')
        self.assertIsNone(self.store.get_meta('web:a:last_action:1'))
        self.assertIsNone(self.store.get_meta('web:a:last_action:2'))
        # Re-opening a current database must not try to migrate twice.
        self.store.close()
        self.store = Store(self.path)
        self.assertEqual(self.store.get_file('a', '1').last_action, 'link')

    def test_hidden_readd_and_stable_destination(self):
        self.store.set_album_dest('a', 'old/folder')
        self.store.set_album_hidden('a', True)
        self.assertEqual(self.store.list_albums(), [])
        self.assertEqual(len(self.store.list_albums(include_hidden=True)), 1)
        self.assertEqual(self.store.get_album('a'), self.album)
        self.store.upsert_album(self.album)
        self.assertEqual(len(self.store.list_albums()), 1)
        self.assertEqual(self.store.get_album_dest('a'), 'old/folder')

    def test_queue_persistence_deduplication_replacement_and_recovery(self):
        rows = [('a', '1', 'download', 'video'), ('a', '2', 'link', 'image')]
        added = self.store.add_work_items(rows + [rows[0]])
        self.assertEqual([w.file_id for w in added], ['1', '2'])
        self.assertEqual([w.seq for w in added], [w.work_id for w in added])
        self.assertEqual(self.store.add_work_items([('a', '1', 'link', 'video')]), [])
        self.store.replace_work_action(added[0].work_id, 'link')
        self.store.update_work_item(added[0].work_id, state='running')
        with self.assertRaises(ValueError):
            self.store.replace_work_action(added[0].work_id, 'download')
        self.store.close()
        self.store = Store(self.path)
        self.assertEqual(self.store.list_work_items('running')[0].action, 'link')
        self.assertEqual(self.store.list_work_items([]), [])
        self.assertEqual(self.store.reset_running_work(), 1)
        self.assertEqual(self.store.reset_running_work(), 0)
        self.assertEqual([w.work_id for w in self.store.list_work_items()], [w.work_id for w in added])
        self.store.delete_work_items([w.work_id for w in added])
        again = self.store.add_work_items(rows)
        self.assertGreater(again[0].seq, added[-1].seq)
        self.assertTrue(all(w.created_at is not None for w in again))

    def test_queue_batch_rollback_and_field_validation(self):
        with self.assertRaises(ValueError):
            self.store.add_work_items([('a', '1', 'link', 'video'), ('a', '2', 'bad', 'image')])
        self.assertEqual(self.store.list_work_items(), [])
        work = self.store.add_work_items([('a', '1', 'link', 'video')])[0]
        for values in ({'state': 'done'}, {'action': 'bad'}, {'lane': 'other'}, {'bad': 1}):
            with self.assertRaises(ValueError):
                self.store.update_work_item(work.work_id, **values)
        with self.assertRaises(KeyError):
            self.store.update_work_item(999, state='running')

    def test_concurrent_queue_insert_has_one_owner(self):
        barrier = threading.Barrier(2)
        results, errors = [], []
        def insert():
            try:
                barrier.wait(timeout=3)
                results.append(self.store.add_work_items([('a', '1', 'link', 'video')]))
            except Exception as error:
                errors.append(error)
        threads = [threading.Thread(target=insert) for _ in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=5)
            self.assertFalse(thread.is_alive())
        self.assertEqual(errors, [])
        self.assertEqual(sum(map(len, results)), 1)

    def test_upsert_preserves_all_state_and_added_at(self):
        changes = dict(status='done', attempts=3, last_error='旧错误', local_path='file',
                       link_url='signed', link_expires=123)
        self.store.update_file('a', '1', **changes)
        before = self.store.list_files('a')[0]
        added = self.store.list_albums()[0].added_at
        self.album.title = '新标题'
        self.album.files[0].name = 'new.mp4'
        self.album.files[0].size = 12
        self.album.files[0].cdn_name = 'cdn.mp4'
        self.store.upsert_album(self.album)
        after = self.store.list_files('a')[0]
        for key, value in changes.items():
            self.assertEqual(getattr(after, key), value)
        self.assertEqual(after.updated_at, before.updated_at)
        self.assertEqual(after.size, 12)
        self.assertEqual(after.cdn_name, 'cdn.mp4')
        self.assertEqual(self.store.list_albums()[0].added_at, added)

    def test_reopen_recovers_only_downloading(self):
        self.store.update_file('a', '1', status='downloading', attempts=2, local_path='saved')
        self.store.update_file('a', '2', status='exported')
        self.store.close()
        self.store = Store(self.path)
        self.store.recover_interrupted()
        one, two = self.store.list_files('a')
        self.assertEqual((one.status, one.attempts, one.local_path), ('pending', 2, 'saved'))
        self.assertEqual(two.status, 'exported')

    def test_validation_and_updated_at(self):
        old = self.store.list_files('a')[0].updated_at
        self.store.update_file('a', '1', status='failed', updated_at=0)
        self.assertGreaterEqual(self.store.list_files('a')[0].updated_at, old)
        with self.assertRaises(ValueError):
            self.store.update_file('a', '1', **{'status=0; DROP TABLE files': 1})
        with self.assertRaises(ValueError):
            self.store.update_file('a', '1', status='invalid')
        with self.assertRaises(KeyError):
            self.store.update_file('a', 'missing', status='done')

    def test_second_live_connection_never_recovers_active_download(self):
        self.store.update_file('a', '1', status='downloading')
        other = Store(self.path)
        try:
            self.assertEqual(other.list_files('a')[0].status, 'downloading')
            self.assertEqual(self.store.list_files('a')[0].status, 'downloading')
            other.set_meta('next_allowed_at', '123')
            self.assertEqual(self.store.get_meta('next_allowed_at'), '123')
            self.assertIsNone(other.get_meta('absent'))
        finally:
            other.close()

    def test_purge_album_deletes_its_records_and_meta_only(self):
        self.store.upsert_album(Album('ab', '另一本', 'url', [AlbumFile('9', '别的.jpg', 's9', '/f/s9')]))
        self.store.set_album_dest('a', 'dest/a')
        self.store.set_album_dest('ab', 'dest/ab')
        self.store.set_album_hidden('a', True)
        keys = ('web:a:folder', 'web:a:last_action:1', 'web:a:last_action:2',
                'web:ab:folder', 'web:ab:last_action:9', 'web:ratelimit:until',
                'web:ratelimit:streak', 'web:lane:image:setting', 'pacer_recorded_at',
                'backoff_until')
        for key in keys:
            self.store.set_meta(key, key)
        self.store.add_work_items([('a', '1', 'download', 'video'), ('ab', '9', 'link', 'image')])
        self.assertEqual(self.store.delete_album_records('a'), 2)
        # The album row, its directory binding, hidden flag and meta are gone.
        self.assertIsNone(self.store.get_album('a'))
        self.assertEqual(self.store.list_files('a'), [])
        self.assertIsNone(self.store.get_album_dest('a'))
        self.assertEqual([s.album_id for s in self.store.list_albums(include_hidden=True)], ['ab'])
        # Nothing of the neighbouring album (or the global keys) is touched,
        # even though 'ab' starts with the purged album id 'a'.
        self.assertEqual(self.store.get_album_dest('ab'), 'dest/ab')
        self.assertEqual([r.file_id for r in self.store.list_files('ab')], ['9'])
        self.assertEqual([w.file_id for w in self.store.list_work_items()], ['9'])
        for key in keys:
            with self.subTest(key=key):
                self.assertEqual(self.store.get_meta(key), None if key.startswith('web:a:') else key)
        self.assertEqual(self.store.delete_album_records('a'), 0)
        self.assertEqual(self.store.delete_album_records('missing'), 0)

    def test_delete_files_by_ids_and_statuses(self):
        self.store.update_file('a', '1', status='done')
        self.store.update_file('a', '2', status='failed', last_error='连接超时')
        self.store.set_meta('web:a:last_action:1', 'link')
        self.store.set_meta('web:a:last_action:2', 'download')
        self.store.set_meta('web:a:folder', 'external')
        self.store.add_work_items([('a', '1', 'download', 'video'), ('a', '2', 'link', 'image')])
        self.assertEqual(self.store.match_file_ids('a', statuses=['done']), ['1'])
        self.assertEqual(self.store.match_file_ids('a', file_ids=['1', '2', 'missing']), ['1', '2'])
        self.assertEqual(self.store.match_file_ids('a', file_ids=['1'], statuses=['failed']), [])
        self.assertEqual(self.store.delete_files('a', statuses=['done']), 1)
        self.assertEqual([r.file_id for r in self.store.list_files('a')], ['2'])
        # Per-file history goes with the record, the album-level hint stays.
        self.assertIsNone(self.store.get_meta('web:a:last_action:1'))
        self.assertEqual(self.store.get_meta('web:a:last_action:2'), 'download')
        self.assertEqual(self.store.get_meta('web:a:folder'), 'external')
        self.assertEqual([w.file_id for w in self.store.list_work_items()], ['2'])
        self.assertEqual(self.store.delete_files('a', file_ids=['2'], statuses=['failed']), 1)
        self.assertEqual(self.store.list_files('a'), [])
        self.assertIsNotNone(self.store.get_album('a'))
        # Unknown albums, files and empty selections are not an error.
        self.assertEqual(self.store.delete_files('a', file_ids=['missing']), 0)
        self.assertEqual(self.store.delete_files('missing', statuses=['done']), 0)
        self.assertEqual(self.store.delete_files('a', file_ids=[]), 0)
        self.assertEqual(self.store.delete_files('a', statuses=[]), 0)
        with self.assertRaises(ValueError):
            self.store.delete_files('a')
        with self.assertRaises(ValueError):
            self.store.delete_files('a', statuses=['nope'])

    def test_readd_after_purge_behaves_like_a_new_album(self):
        self.store.set_album_dest('a', 'old/folder')
        self.store.update_file('a', '1', status='done', local_path='old/folder/视频.mp4')
        self.assertEqual(self.store.delete_album_records('a'), 2)
        self.assertIsNone(self.store.get_album_dest('a'))
        self.store.upsert_album(self.album)
        self.assertEqual(self.store.get_album('a'), self.album)
        self.assertEqual({r.status for r in self.store.list_files('a')}, {'pending'})
        # No history is left to bind a directory: flows.album_dest re-decides.
        self.assertIsNone(self.store.get_album_dest('a'))
        self.assertEqual(len(self.store.list_albums()), 1)

    def test_composite_key_and_thread_access(self):
        self.store.upsert_album(Album('b', '另一本', 'url', [self.album.files[0]]))
        errors = []

        def worker(file_id):
            try:
                for index in range(30):
                    self.store.update_file('a', file_id, attempts=index)
                    self.store.list_albums()
                    self.store.get_album('a')
            except Exception as error:
                errors.append(error)

        threads = [threading.Thread(target=worker, args=(file_id,)) for file_id in ('1', '2')]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=5)
            self.assertFalse(thread.is_alive())
        self.assertEqual(errors, [])
        self.assertEqual(self.store.list_files('b')[0].attempts, 0)
        self.assertEqual(self.store.list_files('a')[0].attempts, 29)


if __name__ == '__main__':
    unittest.main()


class BatchTransactionTests(unittest.TestCase):
    def test_invalid_second_update_rolls_back_first(self):
        from bunkrdl.models import Album, AlbumFile
        store = Store(':memory:')
        try:
            store.upsert_album(Album('a', 'title', 'url', [AlbumFile('1', 'a', 's', 'url')]))
            with self.assertRaises(KeyError):
                store.update_files([('a', '1', {'status': 'exported'}),
                                    ('a', 'missing', {'status': 'exported'})])
            self.assertEqual(store.list_files('a')[0].status, 'pending')
        finally:
            store.close()

    def test_purge_rolls_back_as_one_transaction(self):
        store = Store(':memory:')
        try:
            store.upsert_album(Album('a', 'title', 'url', [AlbumFile('1', 'a', 's', 'url')]))
            store.set_meta('web:a:folder', 'external')
            with patch.object(store, '_meta_keys', side_effect=RuntimeError('boom')):
                with self.assertRaises(RuntimeError):
                    store.delete_album_records('a')
            # The failed purge left the album, its files and its meta intact.
            self.assertIsNotNone(store.get_album('a'))
            self.assertEqual(len(store.list_files('a')), 1)
            self.assertEqual(store.get_meta('web:a:folder'), 'external')
        finally:
            store.close()
