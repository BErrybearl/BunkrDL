"""Thread-safe SQLite persistence for albums and download state."""
from __future__ import annotations

import sqlite3
import threading
import time
from contextlib import closing, contextmanager
from dataclasses import fields
from pathlib import Path

from .models import Album, AlbumFile, AlbumSummary, FileRecord, STATUSES
from .worktypes import WorkItem, ACTIONS, WORK_STATES, LANE_IMAGE, LANE_VIDEO

_FILE_COLUMNS = ', '.join(field.name for field in fields(FileRecord))
_FILE_FILTERS = {
    'all': '', 'image': "kind != 'video'", 'video': "kind = 'video'",
    'unfinished': "status NOT IN ('done', 'skipped')",
    **{status: f"status = '{status}'" for status in ('failed', 'exported', 'done', 'skipped')},
}
_FILE_SORTS = {
    'name': 'LOWER(name)', 'size': 'COALESCE(size, 0)',
    'status': "CASE status WHEN 'pending' THEN 0 WHEN 'downloading' THEN 1 "
              "WHEN 'failed' THEN 2 WHEN 'exported' THEN 3 WHEN 'done' THEN 4 "
              "WHEN 'skipped' THEN 5 ELSE 9 END",
}


def _path_key(path):
    return str(Path(path).absolute()).casefold()


def _absolute_path_key(path):
    return _path_key(path) if path and Path(path).is_absolute() else None


def _prefix_bounds(prefix):
    """Exact range for a prefix scan on the meta primary-key index."""
    return prefix, prefix[:-1] + chr(ord(prefix[-1]) + 1)


def file_record(store, album_id, file_id):
    """One record via the indexed lookup, falling back for simple test stores."""
    get = getattr(store, 'get_file', None)
    if callable(get):
        return get(album_id, file_id)
    return next((record for record in store.list_files(album_id)
                 if record.file_id == file_id), None)


def read_file_name_map(db_path, album_id):
    """Read an album's file_id -> name from an existing database, read-only.

    Used by callers without an open store (for example download_url). Never
    creates, migrates or writes the database; returns None when it cannot be
    opened as a database.
    """
    try:
        uri = Path(db_path).expanduser().resolve().as_uri() + '?mode=ro'
        with closing(sqlite3.connect(uri, uri=True)) as db:
            rows = db.execute(
                'SELECT file_id, name FROM files WHERE album_id=? ORDER BY rowid',
                (album_id,)).fetchall()
    except (sqlite3.Error, OSError):
        return None
    return {row[0]: row[1] for row in rows}


class Store:
    def __init__(self, db_path):
        if str(db_path) != ":memory:":
            Path(db_path).expanduser().parent.mkdir(parents=True, exist_ok=True)
            db_path = str(Path(db_path).expanduser())
        self._lock = threading.RLock()
        self._closed = False
        self._db = sqlite3.connect(db_path, check_same_thread=False)
        self._db.row_factory = sqlite3.Row
        self._db.create_function('path_key', 1, _path_key)
        self._db.create_function('casefold', 1, str.casefold, deterministic=True)
        with self._lock, self._db:
            self._db.execute('PRAGMA busy_timeout=5000')
            if str(db_path) != ':memory:':
                self._db.execute('PRAGMA journal_mode=WAL').fetchone()
            self._db.execute('PRAGMA synchronous=NORMAL')
            self._db.execute('PRAGMA temp_store=MEMORY')
            self._db.executescript("""
                CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS albums (
                    album_id TEXT PRIMARY KEY, title TEXT NOT NULL,
                    url TEXT NOT NULL, added_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS files (
                    album_id TEXT NOT NULL, file_id TEXT NOT NULL,
                    name TEXT NOT NULL, slug TEXT NOT NULL, page_url TEXT NOT NULL,
                    size INTEGER, cdn_name TEXT, kind TEXT NOT NULL, uploaded TEXT,
                    status TEXT NOT NULL DEFAULT 'pending', attempts INTEGER NOT NULL DEFAULT 0,
                    last_error TEXT, local_path TEXT, link_url TEXT, link_expires REAL,
                    last_action TEXT, updated_at REAL, PRIMARY KEY (album_id, file_id)
                );
                CREATE TABLE IF NOT EXISTS work_items (
                    work_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    album_id TEXT NOT NULL, file_id TEXT NOT NULL,
                    action TEXT NOT NULL, seq INTEGER NOT NULL,
                    state TEXT NOT NULL DEFAULT 'queued', lane TEXT NOT NULL,
                    created_at REAL NOT NULL, UNIQUE(album_id, file_id)
                );
                CREATE INDEX IF NOT EXISTS idx_files_album_status ON files(album_id, status);
                CREATE INDEX IF NOT EXISTS idx_files_album_kind ON files(album_id, kind);
                CREATE INDEX IF NOT EXISTS idx_work_items_state_seq
                    ON work_items(state, seq, work_id);
            """)
            self._db.execute('BEGIN IMMEDIATE')
            columns = {row['name'] for row in self._db.execute('PRAGMA table_info(albums)')}
            for name, definition in (('dest_dir', 'TEXT'), ('hidden', 'INTEGER DEFAULT 0')):
                if name not in columns:
                    self._db.execute(f'ALTER TABLE albums ADD COLUMN {name} {definition}')
            self._migrate_files()
            self._init_path_index()

    def _migrate_files(self):
        """Bring an older database to the current schema (inside the init transaction)."""
        db = self._db
        columns = {row['name'] for row in db.execute('PRAGMA table_info(files)')}
        if 'last_action' not in columns:
            db.execute('ALTER TABLE files ADD COLUMN last_action TEXT')
        version = db.execute('PRAGMA user_version').fetchone()[0]
        if version < 1:
            # v0 kept the per-file action in meta; move it onto the record so a
            # retry reads it with the same indexed row it needs anyway.
            prefix = 'web:'
            marker = ':last_action:'
            for key, value in db.execute(
                    "SELECT key, value FROM meta WHERE key LIKE 'web:%:last_action:%'").fetchall():
                album_id, separator, file_id = key[len(prefix):].partition(marker)
                if not separator:
                    continue
                cursor = db.execute(
                    'UPDATE files SET last_action=? WHERE album_id=? AND file_id=?',
                    (value, album_id, file_id))
                if cursor.rowcount:
                    db.execute('DELETE FROM meta WHERE key=?', (key,))
            db.execute('PRAGMA user_version=1')
            version = 1
        if version < 2:
            # Schema v2: every path lookup goes through idx_files_local_path_key;
            # the old single-column index only adds write overhead.
            db.execute('DROP INDEX IF EXISTS idx_files_local_path')
            db.execute('PRAGMA user_version=2')
        db.execute('CREATE INDEX IF NOT EXISTS idx_work_items_state_seq '
                   'ON work_items(state, seq, work_id)')

    @contextmanager
    def _write(self):
        """One write transaction that takes the reserved lock up front.

        SQLite's default DEFERRED transaction starts read-only and upgrades on
        the first write; two connections doing that at once produce SQLITE_BUSY
        instead of waiting. BEGIN IMMEDIATE makes the lock wait happen before
        any work is done, and the busy_timeout applies to it.
        """
        with self._lock:
            started = not self._db.in_transaction
            if started:
                self._db.execute('BEGIN IMMEDIATE')
            try:
                yield self._db
            except BaseException:
                if started and self._db.in_transaction:
                    self._db.rollback()
                raise
            else:
                if started and self._db.in_transaction:
                    self._db.commit()

    def _init_path_index(self):
        db = self._db
        if 'local_path_key' not in {row['name'] for row in db.execute('PRAGMA table_info(files)')}:
            db.execute('ALTER TABLE files ADD COLUMN local_path_key TEXT')
            rows = db.execute("SELECT rowid, local_path FROM files WHERE local_path <> ''").fetchall()
            db.executemany('UPDATE files SET local_path_key=? WHERE rowid=?',
                           ((_absolute_path_key(path), rowid) for rowid, path in rows))
        db.execute("CREATE INDEX IF NOT EXISTS idx_files_local_path_key ON files(local_path_key) "
                   "WHERE local_path IS NOT NULL AND local_path <> ''")
        # 旧版本写入 local_path 时，清掉旧键，后续查询按原始路径判定。
        db.execute("""
            CREATE TRIGGER IF NOT EXISTS invalidate_file_path_key AFTER UPDATE OF local_path ON files
            WHEN NEW.local_path IS NOT OLD.local_path AND NEW.local_path_key IS OLD.local_path_key
            BEGIN
                UPDATE files SET local_path_key=NULL WHERE rowid=NEW.rowid;
            END
        """)

    def recover_interrupted(self):
        """Call only while holding the database JobLock."""
        # A crash may leave an old error beside a record that is being queued
        # again; the retry must not keep showing it as the current failure.
        with self._write() as db:
            db.execute("UPDATE files SET status='pending', last_error=NULL, updated_at=? "
                       "WHERE status='downloading'", (time.time(),))

    def remember_action(self, album_id, file_id, action):
        """Remember the last operation (download/link) tried on a file, so a later
        "retry failed" repeats it whichever interface caused the failure.

        Schema v1 keeps this on the file row. The legacy meta key is still
        written for readers that have not been upgraded to the column yet.
        """
        with self._write() as db:
            db.execute('UPDATE files SET last_action=? WHERE album_id=? AND file_id=?',
                       (action, album_id, file_id))
            db.execute('INSERT INTO meta VALUES (?, ?) ON CONFLICT(key) DO UPDATE '
                       'SET value=excluded.value',
                       (f'web:{album_id}:last_action:{file_id}', str(action)))

    def get_meta(self, key):
        with self._lock:
            row = self._db.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
            return row[0] if row else None

    def set_meta(self, key, value):
        with self._write() as db:
            db.execute("INSERT INTO meta VALUES (?, ?) ON CONFLICT(key) DO UPDATE "
                       "SET value=excluded.value", (key, str(value)))

    def set_meta_many(self, mapping):
        """Write several meta keys in one transaction (one fsync, not N)."""
        rows = [(str(key), str(value)) for key, value in mapping.items()]
        if not rows:
            return
        with self._write() as db:
            db.executemany(
                "INSERT INTO meta VALUES (?, ?) ON CONFLICT(key) DO UPDATE "
                "SET value=excluded.value", rows)

    def get_album_meta(self, album_id):
        """Album row without loading its files; None when the album is gone."""
        with self._lock:
            row = self._db.execute(
                'SELECT album_id, title, url, added_at, dest_dir, hidden '
                'FROM albums WHERE album_id=?', (album_id,)).fetchone()
        return dict(row) if row is not None else None

    def upsert_album(self, album):
        self._upsert_album(album, count_diff=False)

    def upsert_album_diff(self, album) -> dict:
        return self._upsert_album(album, count_diff=True)

    def _upsert_album(self, album, *, count_diff):
        metadata = [f.name for f in fields(AlbumFile)]
        names = ["album_id", *metadata, "updated_at"]
        update = ", ".join(f"{name}=excluded.{name}" for name in metadata)
        with self._write() as db:
            db.execute(
                "INSERT INTO albums (album_id, title, url, added_at) VALUES (?, ?, ?, ?) "
                "ON CONFLICT(album_id) DO UPDATE SET title=excluded.title, url=excluded.url, hidden=0",
                (album.album_id, album.title, album.url, time.time()),
            )
            if count_diff:
                existing = {row[0] for row in db.execute(
                    'SELECT file_id FROM files WHERE album_id=?', (album.album_id,))}
                added = len({file.file_id for file in album.files} - existing)
            db.executemany(
                f"INSERT INTO files ({', '.join(names)}) VALUES "
                f"({', '.join('?' for _ in names)}) "
                f"ON CONFLICT(album_id, file_id) DO UPDATE SET {update}",
                ([album.album_id, *(getattr(file, key) for key in metadata), time.time()]
                 for file in album.files),
            )
            if count_diff:
                total = len(album.files)
                return {'total': total, 'added': added, 'existing': total - added}

    def get_album(self, album_id):
        with self._lock:
            row = self._db.execute("SELECT * FROM albums WHERE album_id=?", (album_id,)).fetchone()
            if row is None:
                return None
            metadata = [f.name for f in fields(AlbumFile)]
            files = [AlbumFile(**{key: getattr(file, key) for key in metadata})
                     for file in self.list_files(album_id)]
            return Album(row["album_id"], row["title"], row["url"], files)

    def list_albums(self, include_hidden=False):
        query = 'SELECT album_id, title, url, added_at FROM albums'
        if not include_hidden:
            query += ' WHERE COALESCE(hidden, 0)=0'
        with self._lock:
            # One grouped scan instead of one status query per album.
            grouped = {}
            for album_id, status, count in self._db.execute(
                    'SELECT album_id, status, COUNT(*) FROM files GROUP BY album_id, status'):
                grouped.setdefault(album_id, {})[status] = count
            result = []
            for row in self._db.execute(query + ' ORDER BY added_at, album_id').fetchall():
                counts = dict.fromkeys(STATUSES, 0)
                counts.update(grouped.get(row['album_id'], {}))
                result.append(AlbumSummary(**dict(row), counts=counts))
            return result

    def set_album_hidden(self, album_id, hidden: bool) -> None:
        with self._write() as db:
            cursor = db.execute('UPDATE albums SET hidden=? WHERE album_id=?',
                                (int(bool(hidden)), album_id))
            if not cursor.rowcount:
                raise KeyError(album_id)

    def get_album_dest(self, album_id) -> str | None:
        with self._lock:
            row = self._db.execute('SELECT dest_dir FROM albums WHERE album_id=?', (album_id,)).fetchone()
            return row['dest_dir'] if row else None

    def set_album_dest(self, album_id, path: str) -> None:
        with self._write() as db:
            cursor = db.execute('UPDATE albums SET dest_dir=? WHERE album_id=?', (path, album_id))
            if not cursor.rowcount:
                raise KeyError(album_id)

    def add_work_items(self, rows) -> list[WorkItem]:
        rows = list(rows)
        for _album_id, _file_id, action, lane in rows:
            self._validate_work({'action': action, 'lane': lane})
        if not rows:
            return []
        now = time.time()
        with self._write() as db:
            start = db.execute('SELECT COALESCE(MAX(work_id), 0) FROM work_items').fetchone()[0]
            added_ids = []
            # AUTOINCREMENT keeps FIFO identities monotonic even after an empty queue.
            for album_id, file_id, action, lane in rows:
                cursor = db.execute(
                    "INSERT INTO work_items (album_id, file_id, action, seq, state, lane, created_at) "
                    "VALUES (?, ?, ?, 0, 'queued', ?, ?) ON CONFLICT(album_id, file_id) DO NOTHING",
                    (album_id, file_id, action, lane, now))
                if cursor.rowcount:
                    added_ids.append(cursor.lastrowid)
            if not added_ids:
                return []
            # seq mirrors work_id for FIFO order; update and read back per batch.
            db.execute('UPDATE work_items SET seq=work_id WHERE work_id > ?', (start,))
            return [WorkItem(**dict(row)) for row in db.execute(
                'SELECT * FROM work_items WHERE work_id > ? ORDER BY work_id', (start,))]

    def list_work_items(self, states=None) -> list[WorkItem]:
        query, params = 'SELECT * FROM work_items', []
        if states is not None:
            params = [states] if isinstance(states, str) else list(states)
            if not params:
                return []
            query += f" WHERE state IN ({', '.join('?' for _ in params)})"
        with self._lock:
            return [WorkItem(**dict(row)) for row in self._db.execute(
                query + ' ORDER BY seq, work_id', params).fetchall()]

    @staticmethod
    def _validate_work(changes):
        allowed = {f.name for f in fields(WorkItem)} - {'work_id'}
        if (set(changes) - allowed
                or ('action' in changes and changes['action'] not in ACTIONS)
                or ('state' in changes and changes['state'] not in WORK_STATES)
                or ('lane' in changes and changes['lane'] not in (LANE_IMAGE, LANE_VIDEO))):
            raise ValueError('未知的工作项字段或状态')

    def update_work_item(self, work_id, **changes) -> None:
        self._validate_work(changes)
        if not changes:
            return
        with self._write() as db:
            cursor = db.execute(
                'UPDATE work_items SET ' + ', '.join(f'{key}=?' for key in changes)
                + ' WHERE work_id=?', [*changes.values(), work_id])
            if not cursor.rowcount:
                raise KeyError(work_id)

    def replace_work_action(self, work_id, action) -> None:
        self._validate_work({'action': action})
        with self._write() as db:
            cursor = db.execute("UPDATE work_items SET action=? WHERE work_id=? AND state='queued'",
                                (action, work_id))
            if not cursor.rowcount:
                raise ValueError('工作项不存在或已开始处理')

    def delete_work_items(self, work_ids) -> None:
        with self._write() as db:
            db.executemany('DELETE FROM work_items WHERE work_id=?', ((i,) for i in work_ids))

    def reset_running_work(self) -> int:
        """Call only at startup, under JobLock and without active workers."""
        with self._write() as db:
            return db.execute("UPDATE work_items SET state='queued' WHERE state='running'").rowcount

    def list_files(self, album_id, status=None, kinds=None):
        query = f"SELECT {_FILE_COLUMNS} FROM files WHERE album_id=?"
        params = [album_id]
        for column, selected in (("status", status), ("kind", kinds)):
            if selected is not None:
                selected = [selected] if isinstance(selected, str) else list(selected)
                if not selected:
                    return []
                query += f" AND {column} IN ({', '.join('?' for _ in selected)})"
                params.extend(selected)
        with self._lock:
            return [FileRecord(**dict(row)) for row in self._db.execute(
                query + " ORDER BY rowid", params
            ).fetchall()]

    def get_file(self, album_id: str, file_id: str) -> FileRecord | None:
        with self._lock:
            row = self._db.execute(f'SELECT {_FILE_COLUMNS} FROM files WHERE album_id=? AND file_id=?',
                                   (album_id, file_id)).fetchone()
            return FileRecord(**dict(row)) if row is not None else None

    def file_name_map(self, album_id: str) -> dict[str, str]:
        """All file ids of one album mapped to their raw names, in album order."""
        with self._lock:
            return {row[0]: row[1] for row in self._db.execute(
                'SELECT file_id, name FROM files WHERE album_id=? ORDER BY rowid', (album_id,))}

    def is_local_path_claimed(self, path_str: str, exclude: tuple[str, str] | None = None) -> bool:
        where = ("local_path IS NOT NULL AND local_path <> '' "
                 'AND EXISTS (SELECT 1 FROM albums WHERE albums.album_id=files.album_id)')
        params = [_path_key(path_str)]
        if exclude is not None:
            where += ' AND NOT (album_id=? AND file_id=?)'
            params.extend(exclude)
        # 绝对路径通过索引定位，相对路径仍以查询时的工作目录为准。
        with self._lock:
            return self._db.execute(
                f'SELECT 1 FROM files WHERE local_path_key=? AND {where} UNION ALL '
                f'SELECT 1 FROM files WHERE local_path_key IS NULL AND path_key(local_path)=? AND {where} LIMIT 1',
                params * 2,
            ).fetchone() is not None

    def queued_file_ids(self, album_id) -> list[str]:
        """File ids whose work item has not started yet, in FIFO order."""
        with self._lock:
            return [row[0] for row in self._db.execute(
                "SELECT file_id FROM work_items WHERE album_id=? AND state='queued' "
                'ORDER BY seq, work_id', (album_id,))]

    def local_path_owners(self) -> dict[str, set[tuple[str, str]]]:
        """Every claimed local path key -> {(album_id, file_id)}.

        Uses the same normalisation as is_local_path_claimed and joins the
        albums table, so records of a deleted album never reserve a path.
        """
        with self._lock:
            rows = self._db.execute(
                'SELECT f.album_id, f.file_id, f.local_path, f.local_path_key FROM files f '
                'JOIN albums a ON a.album_id=f.album_id '
                "WHERE f.local_path IS NOT NULL AND f.local_path <> ''").fetchall()
        owners = {}
        for row in rows:
            key = row['local_path_key'] or _path_key(row['local_path'])
            owners.setdefault(key, set()).add((row['album_id'], row['file_id']))
        return owners

    def album_counts(self, album_id: str) -> dict[str, int]:
        with self._lock:
            counts = dict(self._db.execute('SELECT status, COUNT(*) FROM files WHERE album_id=? GROUP BY status',
                                           (album_id,)))
            return {status: counts.get(status, 0) for status in STATUSES}

    def album_kind_counts(self, album_id: str) -> dict[str, int]:
        """图片 / 视频数量：一次查询走 idx_files_album_kind，不整册取文件。"""
        with self._lock:
            row = self._db.execute(
                "SELECT COALESCE(SUM(kind != 'video'), 0), COALESCE(SUM(kind = 'video'), 0) "
                'FROM files WHERE album_id=?', (album_id,)).fetchone()
        return {'image': int(row[0]), 'video': int(row[1])}

    def album_error_summary(self, album_id: str, limit: int = 5) -> list[dict]:
        """失败文件的错误原因汇总，按条数降序取前 limit 条。"""
        limit = max(1, min(int(limit), 50))
        with self._lock:
            rows = self._db.execute(
                "SELECT last_error, COUNT(*) FROM files WHERE album_id=? AND status='failed' "
                "AND last_error IS NOT NULL AND last_error <> '' "
                'GROUP BY last_error ORDER BY COUNT(*) DESC, last_error LIMIT ?',
                (album_id, limit)).fetchall()
        return [{'reason': row[0], 'count': row[1]} for row in rows]

    @staticmethod
    def _query_scope(album_id, filter_by, search):
        if filter_by not in _FILE_FILTERS:
            raise ValueError('未知的文件筛选条件')
        clause, params = 'album_id=?', [album_id]
        if _FILE_FILTERS[filter_by]:
            clause += ' AND ' + _FILE_FILTERS[filter_by]
        if search:
            clause += ' AND instr(casefold(name), ?) > 0'
            params.append(search.casefold())
        return clause, params

    def query_files(self, album_id: str, *, filter_by: str = 'all', search: str = '',
                    sort_by: str = '', sort_dir: int = 1, page: int = 1, page_size: int = 100) -> dict:
        clause, params = self._query_scope(album_id, filter_by, search)
        if (sort_by and sort_by not in _FILE_SORTS) or sort_dir not in (1, -1):
            raise ValueError('未知的文件排序条件')
        order = 'rowid ASC'
        if sort_by:
            direction = 'ASC' if sort_dir == 1 else 'DESC'
            order = f'{_FILE_SORTS[sort_by]} {direction}, LOWER(name) ASC, rowid ASC'
        page_size = max(1, min(page_size, 500))
        with self._lock, self._db:
            # 计数和取页共用一个读快照，避免其他连接写入时分页错位。
            # 连接若已由隐式事务打开，再发 BEGIN 会报错；仅在空闲时显式开启。
            if not self._db.in_transaction:
                self._db.execute('BEGIN')
            total = self._db.execute(f'SELECT COUNT(*) FROM files WHERE {clause}', params).fetchone()[0]
            pages = max(1, (total + page_size - 1) // page_size)
            page = max(1, min(page, pages))
            rows = self._db.execute(
                f'SELECT {_FILE_COLUMNS} FROM files WHERE {clause} ORDER BY {order} LIMIT ? OFFSET ?',
                [*params, page_size, (page - 1) * page_size],
            ).fetchall()
        return {'items': [FileRecord(**dict(row)) for row in rows], 'total_filtered': total,
                'page': page, 'page_size': page_size, 'pages': pages}

    def query_file_ids(self, album_id: str, *, filter_by: str = 'all', search: str = '') -> list[str]:
        clause, params = self._query_scope(album_id, filter_by, search)
        with self._lock:
            return [row[0] for row in self._db.execute(
                f'SELECT file_id FROM files WHERE {clause} ORDER BY rowid', params)]

    def update_file(self, album_id, file_id, **changes):
        self.update_files([(album_id, file_id, changes)])

    def update_files(self, updates):
        """Apply (album_id, file_id, fields) entries atomically, including validation."""
        allowed = {f.name for f in fields(FileRecord)} - {"album_id", "file_id"}
        with self._write() as db:
            for album_id, file_id, values in updates:
                changes = dict(values)
                if set(changes) - allowed:
                    raise ValueError("未知的文件字段或状态")
                if "status" in changes and changes["status"] not in STATUSES:
                    raise ValueError("未知的文件字段或状态")
                if 'local_path' in changes:
                    changes['local_path_key'] = _absolute_path_key(changes['local_path'])
                changes["updated_at"] = time.time()
                cursor = db.execute(
                    "UPDATE files SET " + ", ".join(f"{key}=?" for key in changes)
                    + " WHERE album_id=? AND file_id=?",
                    [*changes.values(), album_id, file_id],
                )
                if not cursor.rowcount:
                    raise KeyError((album_id, file_id))

    # ---- 清除记录（只删状态库里的记录，磁盘上的文件一律不动） ----
    # Meta keys owned by one album live under `web:<album_id>:` (folder hint,
    # per-file last_action). Album ids match [A-Za-z0-9_-]+, so a trailing colon
    # makes the prefix unambiguous; global keys (web:ratelimit:*, web:lane:*)
    # never start with an album id.
    @staticmethod
    def _meta_keys(db, prefix) -> list[str]:
        # A range scan on the meta primary key; substr() would scan every row.
        return [row[0] for row in db.execute(
            'SELECT key FROM meta WHERE key >= ? AND key < ?',
            _prefix_bounds(prefix))]

    @staticmethod
    def _file_scope(album_id, file_ids, statuses):
        """Build the parameterised WHERE clause shared by match and delete."""
        if file_ids is None and statuses is None:
            raise ValueError('须指定文件 id 或状态')
        clause, params = 'album_id=?', [album_id]
        if file_ids is not None:
            ids = list(dict.fromkeys(file_ids))
            if not ids:
                return None, []
            clause += f" AND file_id IN ({', '.join('?' for _ in ids)})"
            params.extend(ids)
        if statuses is not None:
            states = list(dict.fromkeys(statuses))
            if any(state not in STATUSES for state in states):
                raise ValueError('未知的文件状态')
            if not states:
                return None, []
            clause += f" AND status IN ({', '.join('?' for _ in states)})"
            params.extend(states)
        return clause, params

    def match_file_ids(self, album_id, file_ids=None, statuses=None) -> list[str]:
        """File ids in one album that a purge with these filters would delete."""
        clause, params = self._file_scope(album_id, file_ids, statuses)
        if clause is None:
            return []
        with self._lock:
            return [row[0] for row in self._db.execute(
                f'SELECT file_id FROM files WHERE {clause} ORDER BY rowid', params)]

    def delete_files(self, album_id, file_ids=None, statuses=None) -> int:
        """Delete matching file records of one album; returns how many were removed.

        Also drops their work items and their `last_action` memory, so a later
        re-add or re-enqueue starts without the old history. Disk files are
        never touched. Unknown albums/files simply match nothing.
        """
        clause, params = self._file_scope(album_id, file_ids, statuses)
        if clause is None:
            return 0
        with self._write() as db:
            ids = [row[0] for row in db.execute(
                f'SELECT file_id FROM files WHERE {clause}', params)]
            if not ids:
                return 0
            db.execute(f'DELETE FROM files WHERE {clause}', params)
            db.executemany('DELETE FROM work_items WHERE album_id=? AND file_id=?',
                           [(album_id, file_id) for file_id in ids])
            wanted = set(ids)
            prefix = f'web:{album_id}:last_action:'
            stale = [key for key in self._meta_keys(db, prefix)
                     if key[len(prefix):] in wanted]
            db.executemany('DELETE FROM meta WHERE key=?', [(key,) for key in stale])
            return len(ids)

    def delete_album_records(self, album_id) -> int:
        """Delete every record of one album; returns the number of files removed.

        Removes the album row (title, hidden flag and the directory binding),
        its files, its work items and its `web:<album_id>:*` meta keys, so a
        re-add behaves like a brand-new album and re-decides the download
        directory from the DESIGN rules. Downloaded files stay on disk.
        """
        with self._write() as db:
            ids = [row[0] for row in db.execute(
                'SELECT file_id FROM files WHERE album_id=?', (album_id,))]
            db.execute('DELETE FROM files WHERE album_id=?', (album_id,))
            db.execute('DELETE FROM work_items WHERE album_id=?', (album_id,))
            db.executemany('DELETE FROM meta WHERE key=?', [
                (key,) for key in self._meta_keys(db, f'web:{album_id}:')])
            db.execute('DELETE FROM albums WHERE album_id=?', (album_id,))
            return len(ids)

    def close(self):
        with self._lock:
            if self._closed:
                return
            self._closed = True
            try:
                # Let SQLite refresh planner statistics when it thinks it helps.
                self._db.execute('PRAGMA optimize')
            except Exception:
                pass
            self._db.close()
