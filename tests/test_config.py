import os
import tempfile
import tomllib
import unittest
from pathlib import Path
from unittest.mock import patch

from bunkrdl.config import (EDITABLE_CONFIG_KEYS, config_path, default_home, load_config,
                            save_config_overrides)


class DefaultHomeTests(unittest.TestCase):
    def _home(self, tmp, env=None):
        with patch("pathlib.Path.home", return_value=Path(tmp)), \
                patch.dict(os.environ, {}, clear=False):
            os.environ.pop("BUNKRDL_HOME", None)
            if env:
                os.environ["BUNKRDL_HOME"] = env
            return default_home()

    def test_env_wins(self):
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(self._home(tmp, str(Path(tmp) / "x")), Path(tmp) / "x")

    def test_fresh_uses_new_dir(self):
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(self._home(tmp), Path(tmp) / ".bunkrdl")

    def test_legacy_kept_when_new_missing(self):
        with tempfile.TemporaryDirectory() as tmp:
            legacy = Path(tmp) / ".workhub" / "bunkrdl"
            legacy.mkdir(parents=True)
            (legacy / "state.db").write_bytes(b"x")
            self.assertEqual(self._home(tmp), legacy)
            self.assertEqual((legacy / "state.db").read_bytes(), b"x")

    def test_new_preferred_when_both_exist(self):
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / ".workhub" / "bunkrdl").mkdir(parents=True)
            new = Path(tmp) / ".bunkrdl"
            new.mkdir()
            (new / "state.db").write_bytes(b"x")
            self.assertEqual(self._home(tmp), new)

    def test_empty_new_directory_falls_back_to_legacy_state(self):
        with tempfile.TemporaryDirectory() as tmp:
            legacy = Path(tmp) / ".workhub" / "bunkrdl"
            legacy.mkdir(parents=True)
            (legacy / "state.db").write_bytes(b"x")
            (Path(tmp) / ".bunkrdl").mkdir()
            self.assertEqual(self._home(tmp), legacy)

    def test_new_config_or_state_file_wins_over_legacy(self):
        for name in ("state.db", "config.toml"):
            with self.subTest(name=name), tempfile.TemporaryDirectory() as tmp:
                legacy = Path(tmp) / ".workhub" / "bunkrdl"
                legacy.mkdir(parents=True)
                (legacy / "state.db").write_bytes(b"x")
                new = Path(tmp) / ".bunkrdl"
                new.mkdir()
                (new / name).write_bytes(b"x")
                self.assertEqual(self._home(tmp), new)


class ConfigOverridesTests(unittest.TestCase):
    def setUp(self):
        tmp = self.enterContext(tempfile.TemporaryDirectory())
        self.home = Path(tmp) / "状态 目录"
        self.path = self.home / "config.toml"
        self.enterContext(patch.dict(os.environ, {"BUNKRDL_HOME": str(self.home)}))

    def test_defaults_relax_slow_reads_and_keep_the_failure_threshold(self):
        from bunkrdl.config import Config
        config = Config()
        self.assertEqual((config.api_timeout, config.read_timeout), (30.0, 60.0))
        self.assertEqual(config.fail_pause_after, 3)
        self.assertIn("fail_pause_after", EDITABLE_CONFIG_KEYS)

    def test_config_path_and_save_all_editable_keys(self):
        self.assertEqual(config_path(), self.path)
        self.assertEqual(config_path("custom.toml"), Path("custom.toml"))
        updates = {
            "download_root": str(self.home / '下载 "引号"') + "\\",
            "image_concurrency": 6, "video_concurrency": 3, "web_port": 65535,
            "fail_pause_after": 7,
            "web_request_interval": 0.25, "web_cooldown": 15,
            "domains": ["example.test", "镜像.example.test"],
            "api_url": "http://api.example.test:8080/path?arg=1",
            "sign_url": "https://[::1]/sign", "api_timeout": 9, "read_timeout": 4.5,
        }
        self.assertEqual(set(updates), EDITABLE_CONFIG_KEYS)
        saved = save_config_overrides(updates)
        self.assertEqual(saved, load_config())
        self.assertEqual(tomllib.loads(self.path.read_text(encoding="utf-8")), updates)
        for key, value in updates.items():
            self.assertEqual(getattr(saved, key), value)

    def test_endpoint_candidate_lists_and_fallbacks(self):
        from bunkrdl.config import Config
        default = Config()
        self.assertEqual((default.api_urls, default.sign_urls), ([], []))
        self.assertEqual(default.effective_api_urls(), [default.api_url])
        self.assertEqual(default.effective_sign_urls(), [default.sign_url])
        multiple = Config(api_url="https://only-api.example/base",
                          api_urls=["https://api-a.example/api", "https://api-b.example/api"],
                          sign_url="https://only-sign.example/base",
                          sign_urls=["https://sign-a.example/sign", "https://sign-b.example/sign"])
        self.assertEqual(multiple.effective_api_urls(),
                         ["https://api-a.example/api", "https://api-b.example/api"])
        self.assertEqual(multiple.effective_sign_urls(),
                         ["https://sign-a.example/sign", "https://sign-b.example/sign"])
        urls = multiple.effective_api_urls()
        urls.append("https://mutated.example/api")
        self.assertEqual(len(multiple.api_urls), 2)
        empty = Config(api_url="https://only-api.example/base",
                       sign_url="https://only-sign.example/base",
                       api_urls=[], sign_urls=[])
        self.assertEqual(empty.effective_api_urls(), ["https://only-api.example/base"])
        self.assertEqual(empty.effective_sign_urls(), ["https://only-sign.example/base"])

    def test_endpoint_candidate_lists_load_from_toml(self):
        self.path.parent.mkdir(parents=True)
        self.path.write_text(
            'api_urls = ["https://api-a.example/api", "https://api-b.example/api"]\n'
            'sign_urls = ["https://sign-a.example/sign"]\n', encoding="utf-8")
        config = load_config()
        self.assertEqual(config.effective_api_urls(),
                         ["https://api-a.example/api", "https://api-b.example/api"])
        self.assertEqual(config.effective_sign_urls(), ["https://sign-a.example/sign"])

    def test_paths_use_the_current_environment_per_instance(self):
        from bunkrdl.config import Config
        with tempfile.TemporaryDirectory() as first, tempfile.TemporaryDirectory() as second:
            with patch.dict(os.environ, {"BUNKRDL_HOME": first}):
                one = Config()
            with patch.dict(os.environ, {"BUNKRDL_HOME": second}):
                two = Config()
            self.assertEqual(Path(one.state_db), Path(first) / "state.db")
            self.assertEqual(Path(two.state_db), Path(second) / "state.db")
            self.assertEqual(Path(one.download_root), Path.home() / "Downloads" / "bunkr")

    def test_defaults_are_not_persisted_and_bare_keys_are_used(self):
        saved = save_config_overrides({"read_timeout": 60, "web_port": 12345})
        text = self.path.read_text(encoding="utf-8")
        data = tomllib.loads(text)
        self.assertNotIn("read_timeout", data)
        self.assertEqual(data, {"web_port": 12345})
        self.assertIn("web_port = 12345", text)
        self.assertEqual(saved.read_timeout, 60.0)
        self.assertEqual(saved.web_port, 12345)

    def test_existing_default_override_is_dropped_on_next_save(self):
        self.path.parent.mkdir(parents=True)
        self.path.write_text('read_timeout = 60.0\nweb_port = 12345\n', encoding="utf-8")
        saved = save_config_overrides({"image_concurrency": 4})
        data = tomllib.loads(self.path.read_text(encoding="utf-8"))
        self.assertEqual(data, {"web_port": 12345, "image_concurrency": 4})
        self.assertEqual((saved.read_timeout, saved.web_port, saved.image_concurrency),
                         (60.0, 12345, 4))

    def test_dotted_unknown_keys_stay_quoted(self):
        self.path.parent.mkdir(parents=True)
        self.path.write_text('"unknown.key" = true\n', encoding="utf-8")
        save_config_overrides({"web_port": 12345})
        text = self.path.read_text(encoding="utf-8")
        self.assertIn('"unknown.key" = true', text)
        self.assertIn("web_port = 12345", text)
        self.assertEqual(tomllib.loads(text), {"unknown.key": True, "web_port": 12345})

    def test_existing_known_and_unknown_values_survive_atomic_replace(self):
        explicit = self.home / "custom.toml"
        explicit.parent.mkdir()
        original = ('''web_port = 12345
api_referer = "https://example.test/"
"unknown.key" = { flag = true, day = 2025-02-01, clock = 07:32:00 }
note = "中文\\u007f\\n\\t"
[[extra]]
when = 1979-05-27T07:32:00-04:00
values = ["x", 1, 2.5, false]
''').encode("utf-8")
        explicit.write_bytes(original)
        expected = {**tomllib.loads(original.decode("utf-8")), "image_concurrency": 4}
        replace = os.replace

        def check_replace(source, destination):
            self.assertEqual(source.parent, destination.parent.resolve())
            self.assertEqual(destination.read_bytes(), original)
            self.assertEqual(tomllib.loads(source.read_text(encoding="utf-8")), expected)
            replace(source, destination)

        with patch("bunkrdl.config.os.replace", side_effect=check_replace) as atomic_replace:
            saved = save_config_overrides({"image_concurrency": 4}, path=explicit)
        atomic_replace.assert_called_once()
        self.assertEqual(saved, load_config(explicit))
        self.assertEqual((saved.image_concurrency, saved.web_port, saved.api_referer),
                         (4, 12345, "https://example.test/"))
        self.assertEqual(tomllib.loads(explicit.read_text(encoding="utf-8")), expected)
        self.assertEqual(list(explicit.parent.iterdir()), [explicit])

    def test_invalid_overrides_leave_existing_file_intact(self):
        save_config_overrides({"web_port": 9876})
        original = self.path.read_bytes()
        invalid_updates = (
            {"chunk_size": 32}, {"image_concurrency": 0}, {"image_concurrency": 7},
            {"image_concurrency": 2.0}, {"video_concurrency": True}, {"video_concurrency": 4},
            {"web_port": "123"}, {"web_port": 65536}, {"domains": "example.test"},
            {"fail_pause_after": 0}, {"fail_pause_after": 21}, {"fail_pause_after": 3.0},
            {"fail_pause_after": True},
            {"domains": []}, {"domains": [" "]}, {"domains": [False]}, {"download_root": " "},
            {"download_root": 1}, {"api_url": "ftp://example.test"}, {"api_url": "http:///api"},
            {"sign_url": "https://example.test:65536"}, {"sign_url": "https://not a host/"},
            {"web_request_interval": 0}, {"web_cooldown": -1}, {"api_timeout": float("inf")},
            {"read_timeout": float("nan")}, {"read_timeout": False},
        )
        for updates in invalid_updates:
            with self.subTest(updates=updates):
                with self.assertRaisesRegex(ValueError, r"[\u4e00-\u9fff]"):
                    save_config_overrides({"web_port": 123, **updates})
                self.assertEqual(self.path.read_bytes(), original)

    def test_failed_replace_keeps_original_and_cleans_up_temporary_file(self):
        save_config_overrides({"web_port": 12345})
        original = self.path.read_bytes()
        with patch("bunkrdl.config.os.replace", side_effect=OSError("replace failed")):
            with self.assertRaises(OSError):
                save_config_overrides({"web_port": 54321})
        self.assertEqual(self.path.read_bytes(), original)
        self.assertEqual(list(self.home.iterdir()), [self.path])


if __name__ == "__main__":
    unittest.main()
