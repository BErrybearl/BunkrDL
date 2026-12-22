"""Windows full-path naming budgets stay local to long destinations."""

import os
import tempfile

os.environ["BUNKRDL_HOME"] = os.path.join(tempfile.gettempdir(), f"bunkrdl-tests-{os.getpid()}")

import unittest
from pathlib import Path
from types import SimpleNamespace

from bunkrdl import flows
from bunkrdl.downloader import _partial_paths, _target
from bunkrdl.models import Album
from bunkrdl.names import (MAX_PATH_UNITS, OWNED_SUFFIX_UNITS, fit_component,
                           fit_label, safe_name, unique_names)


def _units(path) -> int:
    return len(os.fspath(path).encode("utf-16-le")) // 2


class PathBudgetTests(unittest.TestCase):
    def setUp(self):
        self.deep = os.path.abspath(os.sep + "d" * 205)

    def test_deep_path_shortens_stem_but_not_extension_or_suffix(self):
        name = safe_name("标题" * 120 + ".mp4")
        fitted = fit_component(name, self.deep, suffix=" (12)",
                               reserve=OWNED_SUFFIX_UNITS, windows=True)
        self.assertTrue(fitted.endswith(" (12).mp4"))
        self.assertLess(_units(fitted), _units(name))
        self.assertLessEqual(_units(os.path.join(self.deep, fitted))
                             + OWNED_SUFFIX_UNITS, MAX_PATH_UNITS)

    def test_numbering_respects_the_same_full_path_budget(self):
        rows = [SimpleNamespace(file_id=str(i), name="a" * 300 + ".mp4")
                for i in range(3)]
        names = unique_names(rows, parent=self.deep, reserve=OWNED_SUFFIX_UNITS,
                             windows=True)
        self.assertEqual(len(set(names.values())), 3)
        for name in names.values():
            self.assertTrue(name.endswith(".mp4"))
            self.assertLessEqual(_units(os.path.join(self.deep, name))
                                 + OWNED_SUFFIX_UNITS, MAX_PATH_UNITS)

    def test_short_paths_and_non_windows_names_are_unchanged(self):
        short = "普通 文件.mp4"
        self.assertEqual(fit_component(safe_name(short), os.path.join(self.deep[:3], "downloads"),
                                       windows=True), short)
        long_name = safe_name("x" * 300 + ".mp4")
        self.assertEqual(fit_component(long_name, self.deep, windows=False), long_name)

    def test_album_label_keeps_identity_and_fits_budget(self):
        label = fit_label("相册" * 100, self.deep, suffix=" [abc]", windows=True)
        self.assertTrue(label.endswith(" [abc]"))
        self.assertLessEqual(_units(os.path.join(self.deep, label)), MAX_PATH_UNITS)

    def test_path_too_deep_fails_clearly(self):
        too_deep = os.path.abspath(os.sep + "d" * 280)
        with self.assertRaisesRegex(ValueError, "路径过长"):
            fit_component("a.mp4", too_deep, windows=True)
        with self.assertRaisesRegex(ValueError, "相册目录名过长"):
            fit_label("album", too_deep, suffix=" [abc]", windows=True)


class LongDestinationIntegrationTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        for part in ("d" * 55, "e" * 55):
            self.root = self.root / part
        self.root.mkdir(parents=True)

    def test_target_and_owned_partials_stay_under_windows_limit(self):
        record = SimpleNamespace(album_id="a", file_id="1", name="长" * 300 + ".mp4",
                                 local_path=None)
        store = SimpleNamespace(file_id="1",
                                list_files=lambda album_id: [record],
                                is_local_path_claimed=lambda path, exclude=None: False)
        target = _target(store, record, self.root)
        self.assertTrue(target.name.endswith(".mp4"))
        self.assertLessEqual(_units(target), MAX_PATH_UNITS)
        part, meta, _ = _partial_paths(target, record)
        self.assertLessEqual(_units(part), MAX_PATH_UNITS)
        self.assertLessEqual(_units(meta), MAX_PATH_UNITS)

    def test_album_destination_uses_the_budget(self):
        config = SimpleNamespace(download_root=str(self.root))
        album = Album("abc", "相册" * 200, "https://example.test/a/abc")
        destination = Path(flows.album_dest(config, album))
        self.assertTrue(destination.name.endswith(" [abc]"))
        self.assertLessEqual(_units(destination), MAX_PATH_UNITS)

    def test_deep_root_long_album_and_long_file_generate_together(self):
        config = SimpleNamespace(download_root=str(self.root))
        album = Album("abc", "相册" * 200, "https://example.test/a/abc")
        destination = Path(flows.album_dest(config, album))
        destination.mkdir(parents=True)

        record = SimpleNamespace(album_id="abc", file_id="1", name="文件" * 200 + ".mp4",
                                 local_path=None)
        store = SimpleNamespace(list_files=lambda album_id: [record],
                                is_local_path_claimed=lambda path, exclude=None: False)
        target = _target(store, record, destination)
        part, meta, _ = _partial_paths(target, record)

        self.assertEqual(target.parent, destination)
        self.assertTrue(target.name.endswith(".mp4"))
        for path in (destination, target, part, meta):
            self.assertLessEqual(_units(path), MAX_PATH_UNITS)

        target.write_bytes(b"target")
        part.write_bytes(b"partial")
        meta.write_text("{}", encoding="utf-8")
        self.assertEqual(target.read_bytes(), b"target")
        self.assertEqual(part.read_bytes(), b"partial")
        self.assertTrue(meta.is_file())


if __name__ == "__main__":
    unittest.main()
