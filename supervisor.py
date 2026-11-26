"""Explicit reconciliation of one owned service process."""

from dataclasses import dataclass
import os
import shutil
import subprocess
import tempfile
from typing import Dict, NamedTuple, Optional, Set, Tuple


@dataclass(frozen=True)
class Status:
    phase: str = "rolling"
    pid: int = None
    next_start: int = None
    last_exit: int = None
    active: Optional["InstanceInfo"] = None
    warming: Optional["InstanceInfo"] = None
    draining: Optional["InstanceInfo"] = None
    last_failure: Optional[str] = None


class InstanceInfo(NamedTuple):
    generation: int
    pid: int
    endpoint: str


class Lease:
    """A dispatcher-owned claim on one active instance."""

    __slots__ = ("_generation", "_pid", "_endpoint", "_token", "_owner")

    def __init__(
        self, generation, pid, endpoint, token=None, owner=None
    ):
        self._generation = generation
        self._pid = pid
        self._endpoint = endpoint
        self._token = token
        self._owner = owner

    @property
    def generation(self):
        return self._generation

    @property
    def pid(self):
        return self._pid

    @property
    def endpoint(self):
        return self._endpoint

    @property
    def _token_value(self):
        return self._token

    @property
    def _owner_token(self):
        return self._owner

    def __repr__(self):
        return (
            f"Lease(generation={self._generation!r}, pid={self._pid!r}, "
            f"endpoint={self._endpoint!r})"
        )

    def __iter__(self):
        yield self._generation
        yield self._pid
        yield self._endpoint


class _Instance:
    __slots__ = (
        "generation",
        "argv",
        "endpoint",
        "proc",
        "start_tick",
        "ready",
        "drain_deadline",
        "tokens",
    )

    def __init__(self, generation, argv, endpoint, proc, start_tick):
        self.generation = generation
        self.argv = argv
        self.endpoint = endpoint
        self.proc = proc
        self.start_tick = start_tick
        self.ready = False
        self.drain_deadline = None
        self.tokens: Set[int] = set()

    @property
    def pid(self):
        return self.proc.pid

    def info(self):
        return InstanceInfo(self.generation, self.pid, self.endpoint)


class Supervisor:
    MAX_LEASES = 1024
    MAX_ARGV_ITEMS = 64
    MAX_ARGV_UTF8 = 16 * 1024

    def __init__(
        self,
        *,
        rolling: bool = False,
        ready_timeout: int = 3,
        drain_timeout: int = 6,
        delay: int = 2,
        max_delay: int = 8,
    ):
        if (
            type(ready_timeout) is not int
            or not 1 <= ready_timeout <= 10000
        ):
            raise ValueError("invalid ready timeout")
        if (
            type(drain_timeout) is not int
            or not 1 <= drain_timeout <= 10000
        ):
            raise ValueError("invalid drain timeout")
        if (
            type(delay) is not int
            or type(max_delay) is not int
            or not 1 <= delay <= max_delay
        ):
            raise ValueError("invalid restart delay")

        self._rolling = bool(rolling)
        self._ready_timeout = ready_timeout
        self._drain_timeout = drain_timeout
        self._base, self._cap = delay, max_delay
        self._delay = delay
        self._desired = None
        self._running_spec = None
        self._child = None
        self._next_start = None
        self._last_exit = None
        self._last_tick = None

        # Rolling-update state.
        self._consumed_target = None
        self._last_failure = None
        self._active: Optional[_Instance] = None
        self._warming: Optional[_Instance] = None
        self._draining: Optional[_Instance] = None
        self._generation = 1
        self._lease_seq = 0
        self._leases: Dict[int, _Instance] = {}
        self._owner = object()
        self._run_dir: Optional[str] = None

    def target(self, argv):
        """Set desired argv or None. Reconcile applies the change."""
        if argv is not None:
            if (
                not isinstance(argv, tuple)
                or not argv
                or not argv[0]
                or any(
                    type(arg) is not str or "\0" in arg for arg in argv
                )
            ):
                raise ValueError("expected a nonempty argv tuple or None")
            if self._rolling:
                if len(argv) > self.MAX_ARGV_ITEMS:
                    raise ValueError("too many argv entries")
                total = 0
                for arg in argv:
                    total += len(arg.encode("utf-8"))
                if total > self.MAX_ARGV_UTF8:
                    raise ValueError("argv is too large in UTF-8 bytes")
        self._desired = argv

    def _validate_tick(self, now):
        if (
            type(now) is not int
            or now < 0
            or (self._last_tick is not None and now < self._last_tick)
        ):
            raise ValueError("ticks must be nonnegative and monotone")
        self._last_tick = now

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
        self._validate_tick(now)
        if not self._rolling:
            return self._reconcile_classic(now)
        return self._reconcile_rolling(now)

    def _reconcile_classic(self, now):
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
                return Status(
                    "running", pid=self._child.pid, last_exit=self._last_exit
                )
            self._last_exit = code
            self._child = None
            self._next_start = now + self._delay
            self._delay = min(self._delay * 2, self._cap)
        if self._next_start is not None and now < self._next_start:
            return Status(
                "backoff",
                next_start=self._next_start,
                last_exit=self._last_exit,
            )
        self._child = subprocess.Popen(
            self._desired, stdin=subprocess.DEVNULL
        )
        self._next_start = None
        return Status(
            "running", pid=self._child.pid, last_exit=self._last_exit
        )

    def wait_child(self, timeout):
        """Observe a real child exit without starting a replacement."""
        if not self._rolling:
            if self._child is None:
                raise RuntimeError("no owned child")
            return self._child.wait(timeout=timeout)

        inst = self._active
        if inst is None:
            raise RuntimeError("no active child")
        code = inst.proc.wait(timeout=timeout)
        self._invalidate_leases(inst)
        self._unlink_endpoint(inst)
        return code

    def close(self):
        if not self._rolling:
            self.target(None)
            self.reconcile(0 if self._last_tick is None else self._last_tick)
            return

        try:
            self.target(None)
            self.reconcile(0 if self._last_tick is None else self._last_tick)
        finally:
            if self._run_dir is not None:
                shutil.rmtree(self._run_dir, ignore_errors=True)
                self._run_dir = None

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    # ------------------------------------------------------------------
    # Rolling mode
    # ------------------------------------------------------------------

    def _ensure_run_dir(self):
        if self._run_dir is None:
            # A fixed short parent keeps the AF_UNIX path well under the
            # Linux/macOS sun_path limit. mkdtemp still makes it private.
            self._run_dir = tempfile.mkdtemp(prefix="sup-", dir="/tmp")
        return self._run_dir

    def _unlink_endpoint(self, inst: _Instance):
        try:
            os.unlink(inst.endpoint)
        except FileNotFoundError:
            pass
        except OSError:
            # Cleanup must not mask process/reconciliation state.  The
            # endpoint lives in a supervisor-private temporary directory.
            pass

    def _invalidate_leases(self, inst: _Instance):
        for token in list(inst.tokens):
            self._leases.pop(token, None)
        inst.tokens.clear()

    def _reap_instance(self, inst: _Instance):
        """Reap and clean one owned direct child, regardless of its state."""
        proc = inst.proc
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=1)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        self._invalidate_leases(inst)
        self._unlink_endpoint(inst)

    def _record_failure(self, reason: str, now: int):
        self._last_failure = reason
        self._next_start = now + self._delay
        self._delay = min(self._delay * 2, self._cap)

    def _spawn_candidate(self, argv: Tuple[str, ...], now: int):
        run_dir = self._ensure_run_dir()
        generation = self._generation
        self._generation += 1
        endpoint = os.path.join(run_dir, f"instance-{generation}.sock")

        env = dict(os.environ)
        env["SUPERVISOR_ENDPOINT"] = endpoint
        try:
            proc = subprocess.Popen(
                argv,
                stdin=subprocess.DEVNULL,
                env=env,
            )
        except OSError:
            self._record_failure("start_error", now)
            return None

        return _Instance(generation, argv, endpoint, proc, now)

    def mark_ready(self, generation: int) -> bool:
        """Confirm the current warming instance after an application check."""
        if type(generation) is not int:
            return False
        inst = self._warming
        if inst is None or inst.generation != generation:
            return False
        if inst.proc.poll() is not None:
            return False
        inst.ready = True
        return True

    def acquire(self) -> Optional[Lease]:
        """Acquire a lease bound to the live active instance."""
        if not self._rolling:
            raise RuntimeError("leases require rolling mode")

        inst = self._active
        if inst is None:
            return None

        # Leases on an exited draining instance are already invalid even if
        # reconciliation has not yet removed its role; do not count them.
        draining = self._draining
        if draining is not None and draining is not inst:
            if draining.proc.poll() is not None:
                self._invalidate_leases(draining)
                self._unlink_endpoint(draining)

        if inst.proc.poll() is not None:
            self._invalidate_leases(inst)
            self._unlink_endpoint(inst)
            return None

        if len(self._leases) >= self.MAX_LEASES:
            raise OverflowError("too many outstanding leases")

        self._lease_seq += 1
        token = self._lease_seq
        lease = Lease(
            inst.generation,
            inst.pid,
            inst.endpoint,
            token,
            self._owner,
        )
        self._leases[token] = inst
        inst.tokens.add(token)
        return lease

    def release(self, lease) -> bool:
        """Return a lease. Only the first valid return is successful."""
        owner = getattr(lease, "_owner_token", None)
        token = getattr(lease, "_token_value", None)
        if owner is not self._owner or type(token) is not int:
            return False
        inst = self._leases.get(token)
        if inst is None:
            return False
        # Observing the child exit at return time also makes the lease invalid.
        if inst.proc.poll() is not None:
            self._invalidate_leases(inst)
            self._unlink_endpoint(inst)
            return False
        self._leases.pop(token, None)
        inst.tokens.discard(token)
        return True

    def _reap_draining_if_due(self, now: int):
        inst = self._draining
        if inst is None:
            return

        code = inst.proc.poll()
        if code is not None:
            self._invalidate_leases(inst)
            self._unlink_endpoint(inst)
            self._draining = None
            return

        if (
            inst.drain_deadline is not None
            and now >= inst.drain_deadline
        ):
            self._reap_instance(inst)
            self._draining = None
            return

        if not inst.tokens:
            self._reap_instance(inst)
            self._draining = None

    def _maybe_start_candidate(self, now: int, desired: Tuple[str, ...]):
        if self._warming is not None:
            return
        if self._next_start is not None and now < self._next_start:
            return

        occupied = (
            (self._active is not None)
            + (self._warming is not None)
            + (self._draining is not None)
        )
        if occupied >= 2:
            return
        if self._active is not None and self._active.argv == desired:
            return

        inst = self._spawn_candidate(desired, now)
        if inst is None:
            return
        self._warming = inst
        self._next_start = None

    def _reconcile_rolling(self, now: int) -> Status:
        desired = self._desired

        # Consume only the final target set since the previous reconcile.
        if desired != self._consumed_target:
            self._consumed_target = desired
            self._delay = self._base
            self._next_start = None
            self._last_failure = None

            # A replaced target cancels its un-promoted candidate without
            # treating that cancellation as an unexpected exit.
            if self._warming is not None:
                self._reap_instance(self._warming)
                self._warming = None

        if desired is None:
            if self._active is not None:
                self._reap_instance(self._active)
                self._active = None
            if self._warming is not None:
                self._reap_instance(self._warming)
                self._warming = None
            if self._draining is not None:
                self._reap_instance(self._draining)
                self._draining = None
            self._leases.clear()
            self._next_start = None
            self._last_failure = None
            return self._rolling_status(now, "stopped")

        # An active child exit removes dispatch eligibility and its leases.
        if self._active is not None:
            inst = self._active
            code = inst.proc.poll()
            if code is not None:
                self._invalidate_leases(inst)
                self._unlink_endpoint(inst)
                self._active = None
                if inst.argv == desired:
                    self._record_failure("exit", now)

        # Observe candidate outcome or promote a timely confirmation.
        if self._warming is not None:
            inst = self._warming
            code = inst.proc.poll()
            deadline = inst.start_tick + self._ready_timeout
            if code is not None:
                self._invalidate_leases(inst)
                self._unlink_endpoint(inst)
                self._warming = None
                # Exited takes precedence over a ready deadline at same tick.
                self._record_failure("exit", now)
            elif now >= deadline:
                self._reap_instance(inst)
                self._warming = None
                self._record_failure("ready_timeout", now)
            elif inst.ready and now < deadline and inst.argv == desired:
                old_active = self._active
                self._active = inst
                self._warming = None
                if old_active is not None:
                    old_active.drain_deadline = now + self._drain_timeout
                    self._draining = old_active

        # Reap an already-due draining instance before its slot can be reused.
        self._reap_draining_if_due(now)

        # The explicitly allowed A -> B -> A revival path.  Reaching here with
        # a retained draining instance means it is alive, within its deadline,
        # and still has a valid lease.
        if (
            self._draining is not None
            and desired == self._draining.argv
        ):
            revived = self._draining
            replaced_active = self._active

            self._draining = None
            revived.drain_deadline = None
            self._active = revived

            if replaced_active is not None and replaced_active is not revived:
                replaced_active.drain_deadline = now + self._drain_timeout
                self._draining = replaced_active

            # Apply the normal no-lease/deadline rule to the newly demoted
            # instance as part of this reconciliation pass.
            self._reap_draining_if_due(now)

        self._maybe_start_candidate(now, desired)
        return self._rolling_status(now)

    def _rolling_status(self, now: int, phase: Optional[str] = None) -> Status:
        active = self._active.info() if self._active is not None else None
        warming = self._warming.info() if self._warming is not None else None
        draining = (
            self._draining.info() if self._draining is not None else None
        )

        if phase is None:
            if active is not None:
                phase = "running"
            elif warming is not None:
                phase = "warming"
            elif draining is not None:
                phase = "draining"
            elif self._next_start is not None and now < self._next_start:
                phase = "backoff"
            else:
                phase = "rolling"

        return Status(
            phase=phase,
            pid=active.pid if active is not None else None,
            next_start=self._next_start,
            active=active,
            warming=warming,
            draining=draining,
            last_failure=self._last_failure,
        )


# Descriptive aliases for callers that prefer the rolling-status name.
RollingStatus = Status
Instance = InstanceInfo
