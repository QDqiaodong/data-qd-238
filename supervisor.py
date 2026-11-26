"""Explicit reconciliation of one owned service process."""
from dataclasses import dataclass
import subprocess


@dataclass(frozen=True)
class Status:
    phase: str
    pid: int = None
    next_start: int = None
    last_exit: int = None


class Supervisor:
    def __init__(self, *, delay=2, max_delay=8):
        if (type(delay) is not int or type(max_delay) is not int
                or not 1 <= delay <= max_delay):
            raise ValueError("invalid restart delay")
        self._base, self._cap = delay, max_delay
        self._delay = delay
        self._desired = None
        self._running_spec = None
        self._child = None
        self._next_start = None
        self._last_exit = None
        self._last_tick = None

    def target(self, argv):
        """Set desired argv or None. Reconcile applies the change."""
        if argv is not None and (not isinstance(argv, tuple) or not argv or not argv[0]
                                 or any(type(arg) is not str or "\0" in arg for arg in argv)):
            raise ValueError("expected a nonempty argv tuple or None")
        self._desired = argv

    def _stop_child(self):
        child = self._child
        if child is not None:
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=1)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
            self._child = None

    def reconcile(self, now):
        if type(now) is not int or now < 0 or (self._last_tick is not None and now < self._last_tick):
            raise ValueError("ticks must be nonnegative and monotone")
        self._last_tick = now
        if self._desired != self._running_spec:
            self._stop_child()
            self._running_spec = self._desired
            self._next_start = self._last_exit = None
            self._delay = self._base
        if self._desired is None:
            return Status("stopped")
        if self._child is not None:
            code = self._child.poll()
            if code is None:
                return Status("running", pid=self._child.pid, last_exit=self._last_exit)
            self._last_exit = code
            self._child = None
            self._next_start = now + self._delay
            self._delay = min(self._delay * 2, self._cap)
        if self._next_start is not None and now < self._next_start:
            return Status("backoff", next_start=self._next_start, last_exit=self._last_exit)
        self._child = subprocess.Popen(self._desired, stdin=subprocess.DEVNULL)
        self._next_start = None
        return Status("running", pid=self._child.pid, last_exit=self._last_exit)

    def wait_child(self, timeout):
        """Observe a real child exit without starting a replacement."""
        if self._child is None:
            raise RuntimeError("no owned child")
        return self._child.wait(timeout=timeout)

    def close(self):
        self.target(None)
        self.reconcile(0 if self._last_tick is None else self._last_tick)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()
