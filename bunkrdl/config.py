"""Default configuration (DESIGN 3) with optional config.toml overrides."""
from __future__ import annotations

import json
import os
import re
import tempfile
import threading
import tomllib
from dataclasses import dataclass, field, fields
from datetime import date, time
from pathlib import Path
from urllib.parse import urlsplit

DEFAULT_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36"
)

_INTEGER_LIMITS = {"image_concurrency": 6, "video_concurrency": 3, "web_port": 65535,
                   "fail_pause_after": 20}
_POSITIVE_NUMBERS = {"web_request_interval", "web_cooldown", "api_timeout", "read_timeout"}
_ENDPOINTS = {"api_url", "sign_url"}
EDITABLE_CONFIG_KEYS = frozenset({"download_root", "domains", *_INTEGER_LIMITS,
                                  *_POSITIVE_NUMBERS, *_ENDPOINTS})
_SAVE_LOCK = threading.Lock()
_BARE_KEY = re.compile(r"[A-Za-z0-9_-]+\Z")


def default_home() -> Path:
    """Data directory: ``$BUNKRDL_HOME``, else ``~/.bunkrdl``.

    Compatibility: when the new directory has neither ``state.db`` nor
    ``config.toml`` and the legacy ``~/.workhub/bunkrdl`` is a directory, the
    legacy directory is kept in use (never moved or modified), so an existing
    state database is not abandoned just because an empty directory appeared.
    """
    env = os.environ.get("BUNKRDL_HOME")
    if env:
        return Path(env).expanduser()
    new = Path.home() / ".bunkrdl"
    legacy = Path.home() / ".workhub" / "bunkrdl"
    # An empty new directory must not silently abandon a legacy state database.
    if (not (new / "state.db").exists() and not (new / "config.toml").exists()
            and legacy.is_dir()):
        return legacy
    return new


@dataclass
class Config:
    # Endpoints (change often; keep configurable)
    domains: list[str] = field(default_factory=lambda: ["bunkr.cr", "bunkr.si", "bunkr.site", "bunkr.ph", "bunkr.pk", "bunkr.ru"])
    api_url: str = "https://dl.bunkr.cr/api/_001_v2"
    api_urls: list[str] = field(default_factory=list)
    api_referer: str = "https://dl.bunkr.cr/"
    sign_url: str = "https://glb-apisign.cdn.cr/sign"
    sign_urls: list[str] = field(default_factory=list)
    user_agent: str = DEFAULT_UA

    link_name_param: bool = True

    # Throttling
    file_delay_min: float = 3.0
    file_delay_max: float = 6.0
    request_interval: float = 1.0
    batch_size: int = 20
    batch_pause: float = 30.0
    max_retries: int = 5          # kept for compatibility; no longer used per file
    quick_retries: int = 2        # fast retries per file before moving on
    quick_backoff_max: float = 60.0
    backoff_base: float = 5.0
    backoff_max: float = 120.0
    consecutive_limit_failures: int = 3
    cooldown: float = 600.0
    timeout: float = 30.0         # legacy value; requests use the two below
    api_timeout: float = 30.0     # page, API and signing requests (metadata and signing)
    read_timeout: float = 60.0    # streamed download reads (slow CDN nodes)
    chunk_size: int = 1 << 16

    # Web scheduler (v3); the CLI keeps the serial settings above
    image_concurrency: int = 2    # 1-6
    video_concurrency: int = 1    # 1-3
    image_gap: float = 1.0        # wait after each image, per slot
    video_gap_min: float = 2.0    # wait after each video, per slot
    video_gap_max: float = 4.0
    web_request_interval: float = 0.7  # shared spacing between request starts
    fail_pause_after: int = 3     # consecutive final failures before pausing all
    web_cooldown: float = 120.0   # first step of the IP-wide cooldown after 429/503
    ratelimit_cooldown_max: float = 900.0  # ceiling of the exponential backoff
    ratelimit_pause_after: int = 4  # consecutive rate-limited files before pausing all

    # Paths; factories are evaluated per instance, so a changed BUNKRDL_HOME applies.
    state_db: str = field(default_factory=lambda: str(default_home() / "state.db"))
    download_root: str = field(
        default_factory=lambda: str(Path.home() / "Downloads" / "bunkr"))

    # Web
    web_host: str = "127.0.0.1"
    web_port: int = 8766

    def effective_api_urls(self) -> list[str]:
        """Configured API candidates, or the single legacy api_url."""
        return list(self.api_urls) if self.api_urls else [self.api_url]

    def effective_sign_urls(self) -> list[str]:
        """Configured signing candidates, or the single legacy sign_url."""
        return list(self.sign_urls) if self.sign_urls else [self.sign_url]


def config_path(path=None) -> Path:
    return Path(path) if path is not None else default_home() / "config.toml"


def _config_from(data):
    known = {f.name for f in fields(Config)}
    return Config(**{key: value for key, value in data.items() if key in known})


def load_config(path: str | os.PathLike | None = None) -> Config:
    """Load defaults, then override with keys from a TOML file if it exists."""
    p = config_path(path)
    if p.is_file():
        with p.open("rb") as fh:
            return _config_from(tomllib.load(fh))
    return Config()


def _nonempty_text(value):
    return isinstance(value, str) and bool(value.strip())


def _http_url(value):
    if not _nonempty_text(value) or any(c.isspace() or ord(c) < 32 or ord(c) == 127 for c in value):
        return False
    try:
        url = urlsplit(value)
        port = url.port
        return (url.scheme in ("http", "https") and bool(url.hostname)
                and "\\" not in url.netloc and (port is None or port > 0))
    except ValueError:
        return False


def _validate_overrides(updates):
    if not isinstance(updates, dict):
        raise ValueError("配置更新必须是字典")
    for key, value in updates.items():
        if key not in EDITABLE_CONFIG_KEYS:
            raise ValueError(f"不可编辑的配置项：{key}")
        if key in _INTEGER_LIMITS:
            maximum = _INTEGER_LIMITS[key]
            if type(value) is not int or not 1 <= value <= maximum:
                raise ValueError(f"{key} 必须是 1 到 {maximum} 之间的整数")
        elif key in _POSITIVE_NUMBERS:
            if type(value) not in (int, float) or not 0 < value < float("inf"):
                raise ValueError(f"{key} 必须是有限正数")
        elif key in _ENDPOINTS:
            if not _http_url(value):
                raise ValueError(f"{key} 必须是有效的 HTTP 或 HTTPS URL")
        elif key == "domains":
            if not isinstance(value, list) or not value or not all(map(_nonempty_text, value)):
                raise ValueError("domains 必须是由非空字符串组成的非空列表")
        elif not _nonempty_text(value):
            raise ValueError(f"{key} 必须是非空字符串")


def _toml_key(key):
    """Write simple names as bare keys; quote everything else (e.g. dotted keys)."""
    return key if _BARE_KEY.match(key) else _toml_string(key)


def _toml_string(value):
    return json.dumps(value, ensure_ascii=False).replace("\x7f", "\\u007f")


def _toml_value(value):
    if isinstance(value, str):
        return _toml_string(value)
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, (date, time)):
        return value.isoformat()
    if isinstance(value, list):
        return "[" + ", ".join(map(_toml_value, value)) + "]"
    if isinstance(value, dict):
        entries = (f"{_toml_string(k)} = {_toml_value(v)}" for k, v in value.items())
        return "{" + ", ".join(entries) + "}"
    raise ValueError("配置包含无法写入 TOML 的值")


def save_config_overrides(updates: dict, path=None) -> Config:
    _validate_overrides(updates)
    p = config_path(path)
    with _SAVE_LOCK:
        try:
            with p.open("rb") as fh:
                data = tomllib.load(fh)
        except FileNotFoundError:
            data = {}
        data.update(updates)
        # Keep only genuine deviations from the defaults: persisting a value that
        # currently equals the default would freeze it when a later release
        # changes that default (for example read_timeout 30 -> 60).
        defaults = Config()
        for key in list(data):
            if hasattr(defaults, key) and getattr(defaults, key) == data[key]:
                del data[key]
        try:
            content = "".join(f"{_toml_key(k)} = {_toml_value(v)}\n"
                              for k, v in data.items()).encode("utf-8")
        except UnicodeEncodeError as error:
            raise ValueError("配置包含无法写入 TOML 的 Unicode 字符") from error

        p.parent.mkdir(parents=True, exist_ok=True)
        temp_path = None
        try:
            with tempfile.NamedTemporaryFile(mode="wb", dir=p.parent, prefix=f".{p.name}.", delete=False) as fh:
                temp_path = Path(fh.name)
                fh.write(content)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(temp_path, p)
        finally:
            if temp_path is not None:
                temp_path.unlink(missing_ok=True)
        return _config_from(data)
