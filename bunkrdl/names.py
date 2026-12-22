"""Shared Windows-safe filenames and deterministic collision handling."""
import os
import re
import unicodedata
from pathlib import Path

# Bidi overrides and isolates: invisible in Explorer but reorder the visible name.
_BIDI_CONTROLS = dict.fromkeys(map(ord, '\u061c\u200e\u200f\u202a\u202b\u202c\u202d'
                                        '\u202e\u2066\u2067\u2068\u2069'), None)
# A lone surrogate cannot be encoded to UTF-8; Windows paths reject it outright.
_SURROGATES = re.compile('[\ud800-\udfff]')


def _clean(name):
    """Normalize once: NFC, no bidi controls, no lone surrogates."""
    if not isinstance(name, str):
        name = str(name)
    if not name.isascii():
        name = unicodedata.normalize('NFC', name)
        name = _SURROGATES.sub('', name).translate(_BIDI_CONTROLS)
    return name


def safe_name(name):
    name = _clean(name)
    name = re.sub(r'[<>:"/\\|?*\x00-\x1f\x7f]', '', name).rstrip('. ')
    # Windows device names remain reserved even with an extension.
    if re.match(r'^(CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9])(?:\.|$)', name, re.I):
        name = '_' + name
    return _fit(name) if name else '未命名'


# Leave 40 units/bytes for the owned .part and .json suffixes.
_NAME_UNITS, _NAME_BYTES = 180 - 40, 240 - 40
OWNED_SUFFIX_UNITS = 40
MAX_PATH_UNITS = 259  # Windows MAX_PATH includes the terminating NUL.
MIN_FILE_STEM_UNITS = 1
MIN_FILE_EXTENSION_UNITS = 8  # Covers common media and archive extensions.
# Album directories leave room for one child file plus the separator before it.
ALBUM_CHILD_RESERVE_UNITS = (
    OWNED_SUFFIX_UNITS + MIN_FILE_STEM_UNITS + MIN_FILE_EXTENSION_UNITS + 1
)


def _truncate(text, units, octets):
    if units <= 0 or octets <= 0:
        return ''
    if text.isascii() and len(text) <= units and len(text) <= octets:
        return text
    result = []
    for char in text:
        u, b = len(char.encode('utf-16-le')) // 2, len(char.encode('utf-8'))
        if u > units or b > octets:
            break
        result.append(char)
        units -= u
        octets -= b
    return ''.join(result)


def _fit(name, suffix=""):
    path = Path(name)
    ext = _truncate(path.suffix, _NAME_UNITS - len(suffix) - 3,
                    _NAME_BYTES - len(suffix) - 9).rstrip('. ')
    tail = suffix + ext
    stem = _truncate(path.stem, _NAME_UNITS - len(tail.encode('utf-16-le')) // 2,
                     _NAME_BYTES - len(tail.encode('utf-8'))).rstrip('. ') or '未命名'
    return (stem + tail).rstrip('. ')


def _units(text) -> int:
    return len(os.fspath(text).encode('utf-16-le')) // 2


def _component_budget(parent, reserve=0, max_units=MAX_PATH_UNITS) -> int:
    base = os.path.abspath(os.fspath(parent)).rstrip('\\/')
    return max_units - _units(base) - 1 - reserve


def _uses_windows_limit(windows):
    return os.name == 'nt' if windows is None else bool(windows)


def _fit_path_name(name, suffix, budget):
    """Fit a filename while keeping its extension and owned suffix intact."""
    path = Path(name)
    tail = suffix + path.suffix
    tail_units = _units(tail)
    if tail_units + 1 > budget:
        raise ValueError('下载路径过长，无法保留扩展名；请缩短下载根目录')
    avail_bytes = _NAME_BYTES - len(tail.encode('utf-8'))
    stem = _truncate(path.stem, budget - tail_units, avail_bytes).rstrip('. ')
    if not stem:
        stem = _truncate('未命名', budget - tail_units, avail_bytes).rstrip('. ') or '_'
    return (stem + tail).rstrip('. ')


def _fit_path_label(text, suffix, budget):
    """Fit a directory label while keeping its identity suffix intact."""
    suffix_units = _units(suffix)
    if suffix_units + 1 > budget:
        raise ValueError('相册目录名过长，无法保留相册标识；请缩短下载根目录')
    avail_bytes = _NAME_BYTES - len(suffix.encode('utf-8'))
    label = _truncate(text, budget - suffix_units, avail_bytes).rstrip('. ')
    if not label:
        label = _truncate('未命名', budget - suffix_units, avail_bytes).rstrip('. ') or '_'
    return (label + suffix).rstrip('. ')


def fit_component(name, parent, suffix="", reserve=0, *,
                  max_units=MAX_PATH_UNITS, windows=None):
    """Fit one path component to the Windows full-path budget.

    Ordinary names keep the historical 180-unit naming rules.  Only when the
    complete path would exceed MAX_PATH and Windows enforcement is active does
    the stem shrink.  The extension and suffix are never dropped.
    """
    ordinary = _fit(name, suffix)
    if not _uses_windows_limit(windows):
        return ordinary
    budget = _component_budget(parent, reserve, max_units)
    if _units(ordinary) <= budget:
        return ordinary
    return _fit_path_name(name, suffix, budget)


def fit_label(text, parent, suffix="", reserve=0, *,
              max_units=MAX_PATH_UNITS, windows=None):
    ordinary = text + suffix
    if not _uses_windows_limit(windows):
        return ordinary
    budget = _component_budget(parent, reserve, max_units)
    if _units(ordinary) <= budget:
        return ordinary
    return _fit_path_label(text, suffix, budget)


def _numbered(name: str, number: int, *, parent=None, reserve=0,
              max_units=MAX_PATH_UNITS, windows=None) -> str:
    suffix = f' ({number})'
    if parent is not None:
        return fit_component(name, parent, suffix=suffix, reserve=reserve,
                             max_units=max_units, windows=windows)
    return _fit(name, suffix)


def unique_names(records, *, parent=None, reserve=0,
                 max_units=MAX_PATH_UNITS, windows=None) -> dict[str, str]:
    """Map file IDs to distinct names in record order, case-insensitively.

    ``next_no`` remembers, per base name, the next suffix worth trying.  Without
    it every repeat rescans ``2, 3, ...`` from the start, which is quadratic for
    large albums of identically named files.
    """
    records = list(records)
    bases, cache = [], {}

    def base_name(raw):
        name = safe_name(raw)
        if parent is None:
            return name
        return fit_component(name, parent, reserve=reserve,
                             max_units=max_units, windows=windows)

    for record in records:
        raw = record.name
        base = cache.get(raw)
        if base is None:
            base = cache[raw] = base_name(raw)
        bases.append(base)
    reserved = {base.casefold() for base in bases}
    used = set()
    next_no = {}
    names = {}
    for record, base in zip(records, bases):
        key = base.casefold()
        name = base
        if key in used:
            number = next_no.get(key, 2)
            while True:
                candidate = _numbered(base, number, parent=parent, reserve=reserve,
                                      max_units=max_units, windows=windows)
                number += 1
                folded = candidate.casefold()
                if folded not in used and folded not in reserved:
                    break
            next_no[key] = number
            name = candidate
        names[record.file_id] = name
        used.add(name.casefold())
    return names
