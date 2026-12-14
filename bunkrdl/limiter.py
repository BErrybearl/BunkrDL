"""Shared request spacing, per-lane slot pacing and the IP-wide rate-limit gate."""
import math
import random
import threading
import time
from datetime import timezone
from email.utils import parsedate_to_datetime


def _seconds(value, default=0.0):
    try:
        number = float(value)
        return number if math.isfinite(number) and number >= 0 else default
    except (TypeError, ValueError, OverflowError):
        return default


def parse_retry_after(value, *, clock=time.time):
    """Return a nonnegative delay from seconds or an HTTP date."""
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        pass
    else:
        return number if math.isfinite(number) and number >= 0 else None
    if not isinstance(value, str):
        return None
    try:
        date = parsedate_to_datetime(value)
        if date.tzinfo is None:
            date = date.replace(tzinfo=timezone.utc)
        return max(0.0, date.timestamp() - clock())
    except (ValueError, OverflowError, OSError):
        return None


class RequestThrottle:
    def __init__(self, interval: float, clock=time.monotonic, sleep=time.sleep):
        self.interval = _seconds(interval)
        self.clock, self.sleep = clock, sleep
        self._lock = threading.Lock()
        # One timeline per host; None uses the default global bucket "".
        self._last = {}

    def set_interval(self, interval):
        with self._lock:
            self.interval = _seconds(interval)

    def acquire(self, stop_event=None, *, host=None) -> bool:
        bucket = host or ""
        while True:
            if stop_event is not None and stop_event.is_set():
                return False
            with self._lock:
                now = self.clock()
                last = self._last.get(bucket)
                delay = 0 if last is None else last + self.interval - now
                if delay <= 0:
                    if stop_event is not None and stop_event.is_set():
                        return False
                    self._last[bucket] = now
                    return True
            # Cancellation must not reserve a future request start.
            if stop_event is not None:
                if stop_event.wait(delay):
                    return False
            else:
                self.sleep(delay)


class RateLimitGate:
    """One cooldown for the whole exit IP, shared by every lane.

    Bunkr throttles the egress IP, not a file kind, so a 429/503 while cooling
    must stop every lane. The gate also remembers how many rate-limited
    results arrived in a row and the resulting deadline, so a restart neither
    loses the cooldown nor restarts the backoff at the smallest step.

    After a cooldown the gate stays in probe mode: exactly one file runs until
    it proves the site answers again. Any success clears the streak; a probe
    that is rate-limited again cools down one step longer.
    """
    DEADLINE = 'web:ratelimit:until'
    STREAK = 'web:ratelimit:streak'
    # Kept apart from the streak: an in-flight success during a cooldown clears
    # the streak but still owes the one-file probe, and a restart must know it.
    PROBE = 'web:ratelimit:probe'
    # v3.1 kept one cooldown per lane; an unexpired one is folded in on load.
    LEGACY_DEADLINES = ('web:lane:image:cooldown_until', 'web:lane:video:cooldown_until')
    MAX_STEP = 60   # keeps 2**(step-1) cheap even if the stored streak is absurd

    def __init__(self, base, store, *, cap=900.0, clock=time.time):
        self.base = _seconds(base)
        self.cap = _seconds(cap, 900.0)
        self.store, self.clock = store, clock
        self._lock = threading.RLock()
        self.until = 0.0
        self.streak = 0
        self.probe = False
        # Wall-clock high-water mark: a backward jump must not turn a stored
        # deadline into an endless cooldown. The bound keeps a sane long
        # Retry-After while capping rollback damage (at least one hour).
        self._rollback_bound = max(self.cap, 3600.0)
        self._seen = None
        # Bumped whenever the streak is reset on purpose (user continue). A
        # rate-limit result produced before that must not add to the new streak.
        self.epoch = 0
        self.started_at = None
        self.pause_after = None

    def set_base(self, base):
        with self._lock:
            self.base = _seconds(base)

    def set_pause_after(self, value):
        """Only for snapshot display; the coordinator owns the actual pause."""
        with self._lock:
            self.pause_after = value

    def _now(self):
        """Read the wall clock, clamping the deadline after a backward jump."""
        now = self.clock()
        if self._seen is None:
            self._seen = now
        elif now < self._seen:
            self._seen = now
            if self.until > now:
                self.until = min(self.until, now + self._rollback_bound)
        else:
            self._seen = now
        return now

    def _clamp_deadline(self, deadline, now):
        if deadline > now + self._rollback_bound:
            return now + self._rollback_bound
        return deadline

    def load(self):
        with self._lock:
            now = self._now()
            stored_deadline = self._clamp_deadline(
                _seconds(self.store.get_meta(self.DEADLINE)), now)
            self.until = max(self.until, stored_deadline)
            legacy = self._clamp_deadline(
                max(_seconds(self.store.get_meta(key)) for key in self.LEGACY_DEADLINES), now)
            folded = legacy > now
            if folded:
                self.until = max(self.until, legacy)
            self.streak = int(_seconds(self.store.get_meta(self.STREAK)))
            stored = self.store.get_meta(self.PROBE)
            if stored is None:
                # Older databases only have the streak; before v3.2 that was the
                # only evidence a probe was still owed.
                self.probe = self.streak > 0 or folded
            else:
                self.probe = str(stored).strip() not in ('', '0', 'False', 'false') or folded
            if folded or stored is None:
                # Publish the derived state so a later restart reads it directly
                # and the legacy lane keys can be ignored from now on.
                self._save()
            return self

    def cooling(self):
        with self._lock:
            return self.until > self._now()

    def allows(self, running):
        """Whether another file may start while ``running`` files are active."""
        with self._lock:
            if self.until > self._now():
                return False
            return not (self.probe and running)

    def delay(self, retry_after=None):
        """Cooldown length: the capped backoff step, or Retry-After if longer.

        The cap only bounds our own exponential step. A site asking for more
        than ``cap`` seconds must still be honoured, so it is applied after the
        cap instead of being truncated by it.
        """
        step = min(max(1, self.streak), self.MAX_STEP)
        backoff = min(self.cap, self.base * (2 ** (step - 1)))
        return max(backoff, _seconds(retry_after))

    def limited(self, retry_after=None, *, epoch=None):
        """Account for one rate-limited result; returns the new deadline.

        When several slots were in flight, their late 429s all belong to the
        same round. Only results from the current epoch add to the streak; a
        stale one still extends the cooldown but must not turn one limit into
        four and trip the automatic pause.
        """
        with self._lock:
            now = self._now()
            wait = self.delay(retry_after)
            stale = epoch is not None and epoch < self.epoch
            if not stale:
                self.streak += 1
                if self.streak == 1:
                    self.started_at = now
                wait = self.delay(retry_after)
            self.until = max(self.until, now + wait)
            self.probe = True
            self._save()
            return self.until

    def succeeded(self):
        """Any finished file clears the streak; a probe is still owed while cooling.

        A success that lands during a cooldown (an in-flight download) already
        proves the site answers, but the rule after the cooldown is still one
        single probe file, so the gate stays in probe mode until then.
        """
        with self._lock:
            state = (0, self.until > self._now())
            if state == (self.streak, self.probe):
                return
            self.streak, self.probe = state
            if not self.streak:
                self.started_at = None
            self._save()

    def failed(self):
        """A non-rate-limit failure proves the site answers: stop probing."""
        with self._lock:
            if self.until > self._now() or not self.probe:
                return
            self.probe = False
            self._save()

    def remaining(self):
        """Seconds left in the cooldown; 0 when a request may go out again."""
        with self._lock:
            now = self._now()
            return min(max(0.0, self.until - now), self._rollback_bound)

    def reset(self):
        """Explicit user "continue": clear the streak, keep an unexpired cooldown.

        Skipping the rest of a cooldown the site demanded would only earn the
        next 429, and a 900 s deadline must not shrink to the 120 s minimum. So
        the deadline is kept as is (dropped only when already past); once it
        passes, exactly one probe file goes out first and the backoff restarts
        from the smallest step because the streak is gone.
        """
        with self._lock:
            self.streak = 0
            self.probe = True
            self.started_at = None
            # A stale result from before this reset must not restart the streak.
            self.epoch += 1
            if self.until <= self._now():
                self.until = 0.0
            self._save()

    def snapshot(self):
        with self._lock:
            cooling = self.until > self._now()
            return {'cooling': cooling, 'until': self.until if cooling else None,
                    'streak': self.streak, 'probe': self.probe,
                    'started_at': self.started_at, 'pause_after': self.pause_after,
                    'epoch': self.epoch}

    def _save(self):
        values = {self.DEADLINE: str(self.until), self.STREAK: str(self.streak),
                  self.PROBE: '1' if self.probe else '0'}
        save = getattr(self.store, 'set_meta_many', None)
        if callable(save):
            save(values)
        else:
            for key, value in values.items():
                self.store.set_meta(key, value)


class LaneLimiter:
    """Each slot owns a post-file deadline; the shared gate stops or damps the lane."""
    def __init__(self, lane, setting, store, *, gap_min=0, gap_max=None,
                 clock=time.time, rng=random, gate=None):
        if lane not in ('image', 'video'):
            raise ValueError('未知通道')
        self.lane, self.store, self.clock, self.rng = lane, store, clock, rng
        self.gate = gate
        self.maximum = 6 if lane == 'image' else 3
        self._lock = threading.RLock()
        self.gap_min = _seconds(gap_min)
        self.gap_max = max(self.gap_min, _seconds(gap_max, self.gap_min))
        self.setting = self.validate(setting)
        self.ready_at = [0.0] * self.maximum
        # Last gate state seen here: cooling or probing. A cooldown outlives
        # every slot's post-file deadline, so leaving it must re-space the slots.
        self._restricted = False

    def key(self, field):
        return f'web:lane:{self.lane}:{field}'

    def validate(self, value):
        if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= self.maximum:
            raise ValueError(f'同时下载数须为 1 至 {self.maximum} 的整数')
        return value

    def load(self):
        with self._lock:
            try:
                self.setting = self.validate(int(self.store.get_meta(self.key('setting'))))
            except (ValueError, TypeError):
                pass

    def set_concurrency(self, value, *, persist=True):
        value = self.validate(value)
        with self._lock:
            if persist:
                self.store.set_meta(self.key('setting'), str(value))
            self.setting = value

    def snapshot(self):
        with self._lock:
            state = self.gate.snapshot() if self.gate is not None else None
            if state is not None and state['cooling']:
                # A cooling gate starts no file at all, in any lane.
                effective, until = 0, state['until']
            elif state is not None and state['probe']:
                effective, until = 1, None
            else:
                effective, until = self.setting, None
            return {'setting': self.setting, 'effective': effective, 'cooldown_until': until}

    def available_slot(self, busy):
        with self._lock:
            if self.gate is not None:
                state = self.gate.snapshot()
                restricted = bool(state['cooling'] or state['probe'])
                if self._restricted and not restricted:
                    # Recovery: while the gate was cooling or probing no slot
                    # refreshed its deadline, so all of them look ready at
                    # once. Re-space every slot by its own gap before any one
                    # of them starts again.
                    self.stagger()
                self._restricted = restricted
                if not self.gate.allows(len(busy)):
                    return None
            if len(busy) >= self.setting:
                return None
            return next((i for i in range(self.setting)
                         if i not in busy and self.ready_at[i] <= self.clock()), None)

    def stagger(self, now=None):
        """Give every slot a fresh post-file gap, one gap apart from each other.

        Slot 0 may start at once (the caller reserves it right away); the rest
        follow one random gap later each, so a recovered lane never fires all
        slots in the same instant. Returns the new deadlines for inspection.
        """
        with self._lock:
            cursor = self.clock() if now is None else now
            for slot in range(self.maximum):
                self.ready_at[slot] = cursor
                cursor += self.rng.uniform(self.gap_min, self.gap_max)
            self._restricted = False
            return list(self.ready_at)

    def finished(self, slot):
        with self._lock:
            self.ready_at[slot] = self.clock() + self.rng.uniform(self.gap_min, self.gap_max)
