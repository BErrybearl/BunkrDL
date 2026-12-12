"""Bunkr metadata, API decoding and fresh CDN signatures."""
from __future__ import annotations

import base64
import html
import json
import re
import threading
import time
from html.parser import HTMLParser
from urllib.parse import parse_qsl, quote, unquote, urlencode, urljoin, urlsplit, urlunsplit

import requests

from .limiter import parse_retry_after
from .models import (Album, AlbumFile, BunkrError, ChallengeRequired,
                     Maintenance, NotFound, RateLimited, ResolvedLink, TransientError, kind_of)
from .requestlog import (STAGE_PAGE, STAGE_RESOLVE, STAGE_SIGN, log_request,
                         tag_error)


class _Page(HTMLParser):
    def __init__(self, text):
        super().__init__(convert_charrefs=True)
        self.meta = {}
        self.file_id = ""
        self.heading = []
        self._h1 = False
        self.feed(text)

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "meta":
            self.meta[attrs.get("property", attrs.get("name", ""))] = attrs.get("content", "")
        if attrs.get("data-file-id"):
            self.file_id = attrs["data-file-id"]
        if tag == "h1":
            self._h1 = True

    def handle_endtag(self, tag):
        if tag == "h1":
            self._h1 = False

    def handle_data(self, data):
        if self._h1:
            self.heading.append(data)


_ALBUM_FILES = re.compile(r"window\.albumFiles\s*=\s*")
# Strings are matched atomically so punctuation inside filenames stays untouched.
_TOKENS = re.compile(r'"(?:\\.|[^"\\])*"|\'(?:\\.|[^\'\\])*\'|([A-Za-z_$][\w$]*)(?=\s*:)|,(?=\s*[}\]])', re.S)

_CHALLENGE_MARKERS = (
    'ddos-guard', '__cf_chl', 'cf-chl-', 'challenge-platform',
    'just a moment...', 'checking your browser', 'attention required! | cloudflare',
)
_CHALLENGE_RE = re.compile('|'.join(map(re.escape, _CHALLENGE_MARKERS)), re.IGNORECASE)

# Gateway/temporary 5xx answers are retried like a network break; 429 and 503
# keep their dedicated RateLimited handling (cooldown and Retry-After).
_TRANSIENT_STATUSES = frozenset({500, 502, 504, 520, 521, 522, 523, 524})


def _album_data(page):
    match = _ALBUM_FILES.search(page)
    if not match:
        raise BunkrError("相册页缺少文件清单")
    source = page[match.end():]

    def convert(m):
        value = m.group()
        if m.group(1):
            return json.dumps(value)
        if value == ",":
            return ""
        if value.startswith('"'):
            return value.replace("\\'", "'")
        value = value[1:-1].replace("\\'", "'").replace('"', '\\"')
        return '"' + value + '"'

    try:
        data, _ = json.JSONDecoder().raw_decode(_TOKENS.sub(convert, source).lstrip())
        if not isinstance(data, list) or any(not isinstance(x, dict) for x in data):
            raise ValueError
        return data
    except (ValueError, TypeError) as exc:
        raise BunkrError("相册文件清单格式无效") from exc


def _maintenance(value):
    return (urlsplit(value).path.lower().endswith(("/maint.mp4", "/maintenance-vid.mp4"))
            or "server under maintenance" in value.lower())


def check_challenge(headers, body):
    """Shared by metadata requests and streamed CDN responses."""
    mitigated = headers.get('cf-mitigated')
    if mitigated is None:
        # A plain dict may carry a differently cased header name.
        mitigated = next((value for key, value in headers.items()
                          if str(key).lower() == 'cf-mitigated'), None)
    if str(mitigated).strip().lower() == 'challenge':
        raise ChallengeRequired('站点要求人机验证，已停止任务')
    text = body.decode('utf-8', errors='ignore') if isinstance(body, bytes) else body
    if _CHALLENGE_RE.search(text or ''):
        raise ChallengeRequired('站点要求人机验证，已停止任务')


def _text(response):
    """Decode a response body once and reuse it on later reads."""
    cached = getattr(response, '_bunkrdl_text', None)
    if cached is None:
        cached = response.text
        response._bunkrdl_text = cached
    return cached


class _MirrorForbidden(ChallengeRequired):
    """Plain HTTP 403, without challenge evidence; one mirror fallback is allowed."""


class BunkrClient:
    def __init__(self, config, session=None, *, throttle=None, fail_fast=False,
                 clock=None, sleep=None, wall_clock=None):
        self.config = config
        self._owns_session = session is None
        self.session = session if session is not None else requests.Session()
        self._clock = clock or time.monotonic
        self._sleep = sleep or time.sleep
        self._wall_clock = wall_clock or time.time
        self._last_request = None
        self._lock = threading.Lock()
        self._throttle = throttle
        self.fail_fast = fail_fast

    @property
    def throttle(self):
        """The shared request gate, also used by the file-body download."""
        return self._throttle

    def reset_session(self):
        """Drop the connection pool after a break or a long pause.

        A timed-out or reset TLS/proxy connection can stay half-open inside the
        pool; reusing it makes every retry fail immediately. An owned Session is
        closed and replaced. A caller-supplied Session is kept (tests and
        embedding code may still hold it), but its adapters are closed so no
        stale socket survives.
        """
        session = self.session
        if self._owns_session:
            try:
                session.close()
            except Exception:
                pass
            self.session = requests.Session()
            return
        try:
            for adapter in list(getattr(session, "adapters", {}).values()):
                adapter.close()
        except Exception:
            pass

    def _request(self, method, url, stage=None, *, stop_event=None, **kwargs):
        headers = {"User-Agent": self.config.user_agent, **kwargs.pop("headers", {})}
        for _ in range(9):
            if self._throttle is not None:
                admitted = (self._throttle.acquire(stop_event) if stop_event is not None
                            else self._throttle.acquire())
                if admitted is False:
                    raise TransientError("请求已停止")
            else:
                with self._lock:
                    if self._last_request is not None:
                        delay = self.config.request_interval - (self._clock() - self._last_request)
                        if delay > 0:
                            self._sleep(delay)
                    self._last_request = self._clock()
            started = time.perf_counter()
            try:
                response = self.session.request(method, url, headers=headers,
                                                timeout=self.config.api_timeout,
                                                allow_redirects=False, **kwargs)
            except requests.RequestException as error:
                tag_error(error, stage, url)
                log_request(stage, method, url, error=error, started=started,
                            config=self.config)
                raise
            response.encoding = "utf-8"
            body = _text(response)
            status = response.status_code
            log_request(stage, method, url, status=status,
                        retry_after=response.headers.get("Retry-After"),
                        bytes=len(response.content) if response.content is not None else None,
                        started=started, config=self.config)
            try:
                check_challenge(response.headers, body)
            except ChallengeRequired as error:
                response.close()
                tag_error(error, stage, url)
                raise
            if status in (429, 503):
                raw_retry = response.headers.get("Retry-After")
                retry = parse_retry_after(raw_retry, clock=self._wall_clock)
                response.close()
                detail = "：文件服务器正在维护" if _maintenance(url) or "maintenance" in body.lower() else ""
                error = RateLimited(f"HTTP {status}{detail}", retry_after=retry)
                error.invalid_retry_after = raw_retry is not None and retry is None
                tag_error(error, stage, url)
                raise error
            if _maintenance(url) or _maintenance(body):
                response.close()
                error = Maintenance("文件服务器正在维护")
                tag_error(error, stage, url)
                raise error
            if status in (400, 404):
                response.close()
                error = NotFound("相册或文件不存在")
                tag_error(error, stage, url)
                raise error
            if status == 403:
                response.close()
                error = _MirrorForbidden("站点要求人机验证或拒绝访问")
                tag_error(error, stage, url)
                raise error
            if status in (301, 302, 303, 307, 308):
                location = response.headers.get("Location")
                response.close()
                if not location:
                    error = BunkrError("服务器重定向缺少地址")
                    tag_error(error, stage, url)
                    raise error
                target = urljoin(url, location)
                parts = urlsplit(target)
                if parts.scheme not in ("http", "https") or not parts.netloc:
                    error = BunkrError("服务器重定向地址无效")
                    tag_error(error, stage, url)
                    raise error
                url = target
                if method != "GET" and status in (301, 302, 303):
                    method = "GET"
                    kwargs.pop("json", None)
                kwargs.pop("params", None)
                continue
            if status in _TRANSIENT_STATUSES:
                response.close()
                error = TransientError(f"HTTP {status}")
                tag_error(error, stage, url)
                raise error
            if status >= 400:
                response.close()
                error = BunkrError(f"服务器返回 HTTP {status}")
                tag_error(error, stage, url)
                raise error
            return response
        error = BunkrError("服务器重定向次数过多")
        tag_error(error, stage, url)
        raise error

    def _page(self, url):
        path = urlsplit(url)
        domains = self.config.domains or [path.netloc]
        if self.fail_fast:
            domains = domains[:2]
        challenged = False
        timed_out = False
        target = None
        for domain in domains:
            root = domain.rstrip("/") if "://" in domain else "https://" + domain
            target = root + path.path + ("?" + path.query if path.query else "")
            try:
                response = self._request("GET", target, stage=STAGE_PAGE)
                actual = response.url or target
                # Some mirrors drop advanced=1 during a redirect.
                if dict(parse_qsl(path.query)).get("advanced") == "1" and dict(parse_qsl(urlsplit(actual).query)).get("advanced") != "1":
                    response.close()
                    parts = urlsplit(actual)
                    query = dict(parse_qsl(parts.query), advanced="1")
                    response = self._request("GET", urlunsplit(parts._replace(query=urlencode(query))),
                                             stage=STAGE_PAGE)
                return response
            except _MirrorForbidden:
                challenged = True
                continue
            except ChallengeRequired:
                if self.fail_fast:
                    raise
                challenged = True
                continue
            except requests.Timeout as exc:
                if "1909" in str(exc):
                    raise BunkrError("Windows 账户已锁定（1909），已停止请求") from None
                if self.fail_fast:
                    error = TransientError("连接超时")
                    tag_error(error, STAGE_PAGE, target)
                    raise error from None
                timed_out = True
                continue
            except requests.ConnectionError as exc:
                if "1909" in str(exc):
                    raise BunkrError("Windows 账户已锁定（1909），已停止请求") from None
                if self.fail_fast:
                    error = TransientError("连接失败")
                    tag_error(error, STAGE_PAGE, target)
                    raise error from None
                continue
            except requests.RequestException:
                error = BunkrError("页面请求失败")
                tag_error(error, STAGE_PAGE, target)
                raise error from None
        if challenged:
            raise ChallengeRequired("所有配置镜像均不可用，部分或全部要求人机验证")
        error = TransientError("连接超时" if timed_out else "连接失败")
        tag_error(error, STAGE_PAGE, target)
        raise error

    @staticmethod
    def _input(url, prefix):
        parts = urlsplit(url)
        if parts.scheme not in ("http", "https") or not parts.netloc:
            raise BunkrError("请输入完整的 Bunkr 链接")
        match = re.fullmatch(r"/(" + prefix + r")/([^/]+)/?", parts.path)
        if not match:
            raise BunkrError("Bunkr 链接路径无效")
        return parts, unquote(match[2])

    def get_album(self, url):
        parts, album_id = self._input(url, "a")
        query = dict(parse_qsl(parts.query), advanced="1")
        response = self._page(urlunsplit(parts._replace(query=urlencode(query), fragment="")))
        try:
            text = _text(response)
            page = _Page(text)
            title = html.unescape(page.meta.get("og:title", "")) or album_id
            root = urlunsplit(urlsplit(response.url)._replace(path="", query="", fragment=""))
            files = []
            for item in _album_data(text):
                try:
                    slug = str(item["slug"])
                    name = item.get("original") or item.get("name") or slug
                    storage = item.get("name")
                    if not storage and item.get("cdnEndpoint"):
                        storage = unquote(urlsplit(item["cdnEndpoint"]).path.rsplit("/", 1)[-1])
                    if not isinstance(name, str) or not isinstance(item["slug"], str):
                        raise ValueError
                    files.append(AlbumFile(
                        file_id=str(item.get("id") or ""), name=name, slug=slug,
                        page_url=root + "/f/" + quote(slug, safe=""),
                        size=int(item["size"]) if item.get("size") is not None else None,
                        cdn_name=storage or None,
                        kind=kind_of(name), uploaded=item.get("timestamp")))
                except (KeyError, TypeError, ValueError):
                    raise BunkrError("相册文件元数据无效") from None
            return Album(album_id, title, root + parts.path, files)
        finally:
            response.close()

    def get_file(self, url):
        _, slug = self._input(url, "f|v|i|d")
        response = self._page(url)
        try:
            page = _Page(_text(response))
            if not page.file_id:
                raise BunkrError("文件页缺少 data-file-id")
            name = unquote(html.unescape("".join(page.heading).strip() or page.meta.get("og:title", ""))) or slug
            return AlbumFile(page.file_id, name, slug, response.url, kind=kind_of(name))
        finally:
            response.close()

    def _json(self, method, url, stage=None, *, stop_event=None, **kwargs):
        try:
            response = self._request(method, url, stage=stage, stop_event=stop_event, **kwargs)
        except requests.Timeout:
            error = TransientError("连接超时")
            tag_error(error, stage, url)
            raise error from None
        except requests.ConnectionError as exc:
            if getattr(exc, "winerror", None) == 1909:
                raise
            error = TransientError("连接失败")
            tag_error(error, stage, url)
            raise error from None
        except requests.RequestException:
            error = BunkrError("接口连接失败")
            tag_error(error, stage, url)
            raise error from None
        try:
            data = response.json()
            if not isinstance(data, dict):
                raise ValueError
            return data
        except ValueError:
            error = BunkrError("接口返回的 JSON 无效")
            tag_error(error, stage, url)
            raise error from None
        finally:
            response.close()

    def resolve(self, file, *, stop_event=None):
        file_id = file.file_id or self.get_file(file.page_url).file_id
        referer = self.config.api_referer
        origin = urlunsplit(urlsplit(referer)._replace(path="", query="", fragment=""))
        headers = {"Referer": referer, "Origin": origin}
        data = self._json("POST", self.config.api_url, stage=STAGE_RESOLVE,
                          stop_event=stop_event, json={"id": str(file_id)}, headers=headers)
        try:
            if data.get("url"):
                direct = data["url"]
                if data.get("encrypted"):
                    key = ("SECRET_KEY_" + str(int(data["timestamp"]) // 3600)).encode()
                    raw = base64.b64decode(direct, validate=True)
                    direct = bytes(b ^ key[i % len(key)] for i, b in enumerate(raw)).decode("utf-8")
            else:
                base = urlsplit(data["mediafiles"])
                direct = urlunsplit(base._replace(path=data["path"], query="", fragment=""))
            parts = urlsplit(direct)
            if parts.scheme not in ("http", "https") or not parts.netloc or not parts.path:
                raise ValueError
        except (KeyError, ValueError, TypeError, UnicodeError):
            error = BunkrError("文件接口的下载地址无效")
            tag_error(error, STAGE_RESOLVE, self.config.api_url)
            raise error from None
        if _maintenance(direct):
            error = Maintenance("文件服务器正在维护")
            tag_error(error, STAGE_RESOLVE, direct)
            raise error
        signature = self._json("GET", self.config.sign_url, stage=STAGE_SIGN,
                               stop_event=stop_event,
                               params={"path": unquote(parts.path)}, headers=headers)
        try:
            token = signature["token"]
            expires = float(signature["ex"])
            if not isinstance(token, str) or not token or not 0 < expires < float("inf"):
                raise ValueError
            query = [(k, v) for k, v in parse_qsl(parts.query, keep_blank_values=True) if k not in ("token", "ex")]
            query.extend((("token", token), ("ex", str(signature["ex"]))))
            signed = urlunsplit(parts._replace(query=urlencode(query), fragment=""))
        except (KeyError, ValueError, TypeError):
            error = BunkrError("签名接口的返回值无效")
            tag_error(error, STAGE_SIGN, self.config.sign_url)
            raise error from None
        return ResolvedLink(signed, referer, unquote(parts.path.rsplit("/", 1)[-1]), expires,
                            {"User-Agent": self.config.user_agent, "Referer": referer})
