"""Explicit reconciliation of one owned service process."""

from dataclasses import dataclass
import os
import selectors
import shutil
import subprocess
import tempfile
from typing import Dict, List, NamedTuple, Optional, Set, Tuple

# Upper bound for a single report budget and per-job report limit.
MAX_REPORT_BUDGET = 1 << 20
# Fixed, bounded read size for draining captured pipes.  Together with the
# operating system's own pipe buffers this is the only temporary space a
# capture may use; nothing is spooled to a file or an unbounded buffer.
_REPORT_READ_CHUNK = 65536
# Safety bound when settling the pipes of an already-reaped child.  With
# close_fds=True the child alone held the write ends, so EOF is immediate
# once the kernel pipe buffer has drained; the timeout only guards surprises.
_REPORT_SETTLE_TIMEOUT = 5.0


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


# ----------------------------------------------------------------------
# A fixed source/worker pair
# ----------------------------------------------------------------------


class Binding:
    """A read-only pairing claim handed to a trusted configuration adapter."""

    __slots__ = ("_source", "_worker", "_token", "_owner", "_confirmed")

    def __init__(
        self, source: InstanceInfo, worker: InstanceInfo, token, owner
    ):
        self._source = source
        self._worker = worker
        self._token = token
        self._owner = owner
        self._confirmed = False

    @property
    def source(self):
        return self._source

    @property
    def worker(self):
        return self._worker

    def __repr__(self):
        return (
            f"Binding(source={self._source!r}, "
            f"worker={self._worker!r})"
        )


class DependencyStatus(NamedTuple):
    """One read-only reconciliation result for a source/worker pair."""

    source: Status
    worker: Optional[InstanceInfo]
    pending_binding: Optional[Binding]
    worker_serving: bool


class DependencySupervisor:
    """Reconcile a fixed upstream ``source`` and downstream ``worker``.

    The source follows the rolling candidate/confirmation/backoff rules for
    a single instance.  The worker is started only below a live active
    source and becomes dispatch-eligible only after a binding between the
    current source and worker is confirmed and observed by a later
    reconciliation.
    """

    MAX_LEASES = 1024
    MAX_ARGV_ITEMS = 64
    MAX_ARGV_UTF8 = 16 * 1024

    def __init__(
        self,
        source_argv,
        worker_argv,
        *,
        ready_timeout: int = 3,
        delay: int = 2,
        max_delay: int = 8,
    ):
        self._validate_argv(source_argv)
        self._validate_argv(worker_argv)
        if (
            type(ready_timeout) is not int
            or not 1 <= ready_timeout <= 10000
        ):
            raise ValueError("invalid ready timeout")
        if (
            type(delay) is not int
            or type(max_delay) is not int
            or not 1 <= delay <= max_delay
        ):
            raise ValueError("invalid restart delay")

        self._source_argv = source_argv
        self._worker_argv = worker_argv
        self._ready_timeout = ready_timeout
        self._base, self._cap = delay, max_delay

        self._source_active: Optional[_Instance] = None
        self._source_warming: Optional[_Instance] = None
        self._source_next_start: Optional[int] = None
        self._source_delay = delay
        self._source_last_failure: Optional[str] = None

        self._worker: Optional[_Instance] = None
        self._worker_served = False
        self._worker_next_start: Optional[int] = None
        self._worker_delay = delay
        self._worker_serving = False

        self._pending: Optional[Binding] = None
        self._generation = 1
        self._binding_seq = 0
        self._lease_seq = 0
        self._source_leases: Dict[int, _Instance] = {}
        self._worker_leases: Dict[int, _Instance] = {}
        self._owner = object()
        self._run_dir: Optional[str] = None
        self._last_tick: Optional[int] = None
        self._closed = False

    # ------------------------------------------------------------------
    # Validation and small shared mechanics
    # ------------------------------------------------------------------

    @classmethod
    def _validate_argv(cls, argv):
        if (
            not isinstance(argv, tuple)
            or not argv
            or not argv[0]
            or any(
                type(arg) is not str or "\0" in arg for arg in argv
            )
        ):
            raise ValueError("expected a nonempty argv tuple")
        if len(argv) > cls.MAX_ARGV_ITEMS:
            raise ValueError("too many argv entries")
        total = 0
        for arg in argv:
            total += len(arg.encode("utf-8"))
        if total > cls.MAX_ARGV_UTF8:
            raise ValueError("argv is too large in UTF-8 bytes")

    def _validate_tick(self, now):
        if (
            type(now) is not int
            or now < 0
            or (self._last_tick is not None and now < self._last_tick)
        ):
            raise ValueError("ticks must be nonnegative and monotone")
        self._last_tick = now

    def _ensure_run_dir(self):
        if self._run_dir is None:
            self._run_dir = tempfile.mkdtemp(prefix="dep-", dir="/tmp")
        return self._run_dir

    def _unlink_endpoint(self, inst: _Instance):
        try:
            os.unlink(inst.endpoint)
        except FileNotFoundError:
            pass
        except OSError:
            pass

    def _invalidate_leases(
        self, inst: _Instance, leases: Dict[int, _Instance]
    ):
        for token in list(inst.tokens):
            leases.pop(token, None)
        inst.tokens.clear()

    def _spawn(self, argv: Tuple[str, ...], now: int):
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
            return None
        return _Instance(generation, argv, endpoint, proc, now)

    def _reap(self, inst: _Instance, leases: Dict[int, _Instance]):
        proc = inst.proc
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=1)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        self._invalidate_leases(inst, leases)
        self._unlink_endpoint(inst)

    def _record_source_failure(self, reason: str, now: int):
        self._source_last_failure = reason
        self._source_next_start = now + self._source_delay
        self._source_delay = min(self._source_delay * 2, self._cap)

    def _record_worker_failure(self, now: int):
        self._worker_next_start = now + self._worker_delay
        self._worker_delay = min(self._worker_delay * 2, self._cap)

    def _new_lease(
        self, inst: _Instance, leases: Dict[int, _Instance]
    ) -> Lease:
        if len(leases) >= self.MAX_LEASES:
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
        leases[token] = inst
        inst.tokens.add(token)
        return lease

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def reconcile(self, now: int) -> DependencyStatus:
        if self._closed:
            raise RuntimeError("supervisor is closed")
        self._validate_tick(now)

        source_lost, source_promoted = self._reconcile_source(now)
        self._reconcile_worker(now, source_lost, source_promoted)
        return self._status(now)

    def mark_source_ready(self, generation: int) -> bool:
        """Confirm the current source candidate after an application check."""
        if self._closed or type(generation) is not int:
            return False
        inst = self._source_warming
        if inst is None or inst.generation != generation:
            return False
        if inst.proc.poll() is not None:
            return False
        inst.ready = True
        return True

    def confirm_binding(self, binding) -> bool:
        """Record that a trusted adapter verified a pending binding."""
        if self._closed:
            return False
        pending = self._pending
        if (
            not isinstance(binding, Binding)
            or binding._owner is not self._owner
            or binding is not pending
        ):
            return False
        if not self._pair_alive(pending):
            return False
        binding._confirmed = True
        return True

    def acquire(self, role: str) -> Optional[Lease]:
        """Acquire a lease for ``source`` or ``worker``, or return None."""
        if role not in ("source", "worker"):
            raise ValueError("role must be 'source' or 'worker'")
        if self._closed:
            return None
        if role == "source":
            return self._acquire_source()
        return self._acquire_worker()

    def release(self, lease) -> bool:
        """Return a lease. Only the first valid return is successful."""
        owner = getattr(lease, "_owner_token", None)
        token = getattr(lease, "_token_value", None)
        if owner is not self._owner or type(token) is not int:
            return False
        if self._closed:
            return False
        inst = self._source_leases.get(token)
        leases = self._source_leases
        if inst is None:
            inst = self._worker_leases.get(token)
            leases = self._worker_leases
        if inst is None:
            return False
        if inst.proc.poll() is not None:
            self._invalidate_leases(inst, leases)
            self._unlink_endpoint(inst)
            return False
        leases.pop(token, None)
        inst.tokens.discard(token)
        return True

    def close(self):
        """Idempotently reap both roles and invalidate every claim."""
        if self._closed:
            return
        self._closed = True
        try:
            if self._source_active is not None:
                self._reap(self._source_active, self._source_leases)
                self._source_active = None
            if self._source_warming is not None:
                self._reap(self._source_warming, self._source_leases)
                self._source_warming = None
            if self._worker is not None:
                self._reap(self._worker, self._worker_leases)
                self._worker = None
            self._pending = None
            self._worker_serving = False
            self._source_leases.clear()
            self._worker_leases.clear()
            self._source_next_start = None
            self._worker_next_start = None
        finally:
            if self._run_dir is not None:
                shutil.rmtree(self._run_dir, ignore_errors=True)
                self._run_dir = None

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    # ------------------------------------------------------------------
    # Reconciliation internals
    # ------------------------------------------------------------------

    def _pair_alive(self, binding: Binding) -> bool:
        source = self._source_active
        worker = self._worker
        if source is None or worker is None:
            return False
        if source.proc.poll() is not None or worker.proc.poll() is not None:
            return False
        return (
            binding._source == source.info()
            and binding._worker == worker.info()
        )

    def _reconcile_source(self, now: int):
        lost = False
        promoted = False

        if self._source_active is not None:
            inst = self._source_active
            if inst.proc.poll() is not None:
                self._invalidate_leases(inst, self._source_leases)
                self._unlink_endpoint(inst)
                self._source_active = None
                self._record_source_failure("exit", now)
                lost = True

        if self._source_warming is not None:
            inst = self._source_warming
            code = inst.proc.poll()
            deadline = inst.start_tick + self._ready_timeout
            if code is not None:
                self._invalidate_leases(inst, self._source_leases)
                self._unlink_endpoint(inst)
                self._source_warming = None
                self._record_source_failure("exit", now)
            elif now >= deadline:
                self._reap(inst, self._source_leases)
                self._source_warming = None
                self._record_source_failure("ready_timeout", now)
            elif inst.ready:
                self._source_active = inst
                self._source_warming = None
                promoted = True

        if promoted:
            # A different upstream may use a fresh downstream retry budget.
            self._worker_delay = self._base
            self._worker_next_start = None

        if (
            self._source_active is None
            and self._source_warming is None
            and (
                self._source_next_start is None
                or now >= self._source_next_start
            )
        ):
            inst = self._spawn(self._source_argv, now)
            if inst is None:
                self._record_source_failure("start_error", now)
            else:
                self._source_warming = inst
                self._source_next_start = None

        return lost, promoted

    def _reconcile_worker(self, now: int, source_lost: bool, promoted: bool):
        if source_lost or promoted:
            self._pending = None
            self._worker_serving = False

        # An never-bound worker may not wait across an upstream outage.
        if (
            source_lost
            and self._worker is not None
            and not self._worker_served
        ):
            inst = self._worker
            if inst.proc.poll() is None:
                self._reap(inst, self._worker_leases)
            else:
                self._invalidate_leases(inst, self._worker_leases)
                self._unlink_endpoint(inst)
                self._record_worker_failure(now)
            self._worker = None

        worker = self._worker
        if worker is not None:
            if worker.proc.poll() is not None:
                self._invalidate_leases(worker, self._worker_leases)
                self._unlink_endpoint(worker)
                self._worker = None
                self._pending = None
                self._worker_serving = False
                self._worker_served = False
                self._record_worker_failure(now)
                worker = None
            else:
                if self._pending is not None and not self._pair_alive(
                    self._pending
                ):
                    self._pending = None
                    self._worker_serving = False

                # Only a freshly launched, not-yet-serving worker has a
                # candidate deadline.  A retained worker waiting across
                # upstream faults keeps its process and in-process state.
                if (
                    not self._worker_served
                    and now >= worker.start_tick + self._ready_timeout
                ):
                    self._reap(worker, self._worker_leases)
                    self._worker = None
                    self._pending = None
                    self._worker_serving = False
                    self._record_worker_failure(now)
                    worker = None

        # Confirm a previously recorded binding only through reconciliation.
        pending = self._pending
        if (
            worker is not None
            and pending is not None
            and pending._confirmed
            and self._pair_alive(pending)
        ):
            self._worker_serving = True
            self._worker_served = True
            self._pending = None

        # Start a worker only below a live active source.
        if worker is None and self._source_active is not None:
            if (
                self._source_active.proc.poll() is None
                and (
                    self._worker_next_start is None
                    or now >= self._worker_next_start
                )
            ):
                inst = self._spawn(self._worker_argv, now)
                if inst is None:
                    self._record_worker_failure(now)
                else:
                    self._worker = inst
                    self._worker_served = False
                    self._worker_next_start = None
                    worker = inst

        if (
            worker is not None
            and not self._worker_serving
            and self._pending is None
            and self._source_active is not None
            and self._source_active.proc.poll() is None
            and worker.proc.poll() is None
        ):
            self._binding_seq += 1
            self._pending = Binding(
                self._source_active.info(),
                worker.info(),
                self._binding_seq,
                self._owner,
            )

    def _status(self, now: int) -> DependencyStatus:
        active = (
            self._source_active.info()
            if self._source_active is not None
            else None
        )
        warming = (
            self._source_warming.info()
            if self._source_warming is not None
            else None
        )
        if active is not None:
            phase = "running"
        elif warming is not None:
            phase = "warming"
        elif (
            self._source_next_start is not None
            and now < self._source_next_start
        ):
            phase = "backoff"
        else:
            phase = "rolling"

        source_status = Status(
            phase=phase,
            pid=active.pid if active is not None else None,
            next_start=self._source_next_start,
            active=active,
            warming=warming,
            last_failure=self._source_last_failure,
        )
        worker = self._worker.info() if self._worker is not None else None
        return DependencyStatus(
            source_status,
            worker,
            self._pending,
            self._worker_serving,
        )

    def _acquire_source(self) -> Optional[Lease]:
        inst = self._source_active
        if inst is None:
            return None
        if inst.proc.poll() is not None:
            self._invalidate_leases(inst, self._source_leases)
            self._unlink_endpoint(inst)
            return None
        return self._new_lease(inst, self._source_leases)

    def _acquire_worker(self) -> Optional[Lease]:
        worker = self._worker
        source = self._source_active
        if worker is None or not self._worker_serving:
            return None
        if worker.proc.poll() is not None:
            self._invalidate_leases(worker, self._worker_leases)
            self._unlink_endpoint(worker)
            self._worker_serving = False
            return None

        # A source exit between reconciles immediately revokes downstream
        # dispatch even while the worker process is still healthy.
        if source is None or source.proc.poll() is not None:
            self._worker_serving = False
            if source is not None:
                self._invalidate_leases(source, self._source_leases)
                self._unlink_endpoint(source)
            return None
        return self._new_lease(worker, self._worker_leases)


# ----------------------------------------------------------------------
# One supervised service sharing the host's admission slots with jobs
# ----------------------------------------------------------------------


class RunningJob(NamedTuple):
    """Read-only view of a dispatched diagnostic job."""

    job_id: int
    pid: int
    slots: int
    deadline: int


class HostStatus(NamedTuple):
    """Read-only reconciliation view for a :class:`HostSupervisor`."""

    service_pid: Optional[int]
    service_next_start: Optional[int]
    service_last_failure: Optional[str]
    queued: Tuple[int, ...]
    running: Tuple[RunningJob, ...]


class JobResult(NamedTuple):
    """The once-available terminal outcome of a diagnostic job.

    Jobs without report capture keep their original two-field shape.
    Capturing jobs additionally carry ``report_state`` and the two raw
    byte streams (each ``None`` unless the state is ``"complete"``).
    """

    outcome: str
    returncode: Optional[int]
    report_state: Optional[str] = None
    stdout: Optional[bytes] = None
    stderr: Optional[bytes] = None


def _validate_host_argv(argv):
    if (
        not isinstance(argv, tuple)
        or not argv
        or not argv[0]
        or any(type(arg) is not str or "\0" in arg for arg in argv)
    ):
        raise ValueError("expected a nonempty argv tuple")
    if len(argv) > Supervisor.MAX_ARGV_ITEMS:
        raise ValueError("too many argv entries")
    total = 0
    for arg in argv:
        total += len(arg.encode("utf-8"))
    if total > Supervisor.MAX_ARGV_UTF8:
        raise ValueError("argv is too large in UTF-8 bytes")


def _reap_child(proc):
    """Terminate as needed and fully reap one direct child process."""
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=1)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
    return proc.returncode


class _ReportCapture:
    """Bounded, non-blocking capture of one job's two standard streams.

    Both file descriptors are drained on every reconciliation, regardless
    of whether the caller is also taking results, so a diagnostic that
    writes more than a pipe can hold never blocks.  Bytes are retained only
    while the combined size stays at or below the job's limit; once the
    total exceeds the limit the whole report is marked ``overflow`` and no
    further evidence is buffered (the pipes are still drained).
    """

    __slots__ = ("limit", "out_buf", "err_buf", "total", "overflow", "io_error")

    def __init__(self, limit):
        self.limit = limit
        self.out_buf = bytearray()
        self.err_buf = bytearray()
        self.total = 0
        self.overflow = False
        self.io_error = False

    def _absorb(self, buf, data):
        room = self.limit - self.total
        if room > 0:
            buf.extend(data[:room])
        self.total += len(data)
        if self.total > self.limit:
            # A truncated prefix must never be handed out as complete
            # evidence: discard the retained bytes for this report.
            self.overflow = True
            self.out_buf = bytearray()
            self.err_buf = bytearray()

    def drain_fd(self, fd, buf):
        """Read every byte currently available on one non-blocking fd."""
        while True:
            try:
                data = os.read(fd, _REPORT_READ_CHUNK)
            except BlockingIOError:
                return
            except OSError:
                self.io_error = True
                return
            if not data:
                return
            self._absorb(buf, data)

    def drain(self, stdout_fd, stderr_fd):
        self.drain_fd(stdout_fd, self.out_buf)
        self.drain_fd(stderr_fd, self.err_buf)

    def settle(self, proc):
        """Drain both streams to EOF after the child has been reaped."""
        selector = selectors.DefaultSelector()
        fds = (proc.stdout.fileno(), proc.stderr.fileno())
        for fd in fds:
            selector.register(fd, selectors.EVENT_READ)
        try:
            open_fds = set(fds)
            while open_fds:
                events = selector.select(timeout=_REPORT_SETTLE_TIMEOUT)
                if not events:
                    # select timed out with no readable fd: never leave a
                    # reconcile waiting forever on a wedged descriptor.
                    self.io_error = True
                    break
                for key, _ in events:
                    fd = key.fd
                    try:
                        data = os.read(fd, _REPORT_READ_CHUNK)
                    except OSError:
                        self.io_error = True
                        selector.unregister(fd)
                        open_fds.discard(fd)
                        continue
                    if not data:
                        selector.unregister(fd)
                        open_fds.discard(fd)
                        continue
                    self._absorb(
                        self.out_buf if fd == fds[0] else self.err_buf, data
                    )
        finally:
            selector.close()

    def finalize(self):
        """Return the (state, stdout, stderr) triple for a finished job."""
        if self.io_error:
            return "capture_error", None, None
        if self.overflow:
            return "overflow", None, None
        return "complete", bytes(self.out_buf), bytes(self.err_buf)


class _HostJob:
    __slots__ = (
        "job_id",
        "argv",
        "slots",
        "max_ticks",
        "interruptible",
        "proc",
        "start_tick",
        "deadline",
        "borrowed",
        "dispatch_seq",
        "result",
        "report_limit",
        "report_discardable",
        "capture",
    )

    def __init__(
        self,
        job_id,
        argv,
        slots,
        max_ticks,
        interruptible,
        report_limit=None,
        report_discardable=False,
    ):
        self.job_id = job_id
        self.argv = argv
        self.slots = slots
        self.max_ticks = max_ticks
        self.interruptible = interruptible
        self.proc: Optional[subprocess.Popen] = None
        self.start_tick: Optional[int] = None
        self.deadline: Optional[int] = None
        self.borrowed = False
        self.dispatch_seq: Optional[int] = None
        self.result: Optional[JobResult] = None
        self.report_limit = report_limit
        self.report_discardable = report_discardable
        self.capture: Optional[_ReportCapture] = None

    @property
    def captures(self):
        return self.report_limit is not None


class HostSupervisor:
    """Supervise one persistent service while admitting one-off jobs.

    The service keeps its single-process lifecycle (poll, reap and the
    doubling backoff) from the classic :class:`Supervisor`.  Jobs consume the
    remaining admission slots; while the service is in backoff they may
    temporarily borrow its reserved slots under the documented admission
    rules, and interruptible borrowers may be reclaimed when the service is
    due to restart.
    """

    MAX_JOBS = 64

    def __init__(
        self,
        service_argv,
        *,
        total_slots,
        service_slots,
        delay=2,
        max_delay=8,
        report_budget=None,
    ):
        _validate_host_argv(service_argv)
        if type(total_slots) is not int or not 2 <= total_slots <= 16:
            raise ValueError("total_slots must be an int in [2, 16]")
        if (
            type(service_slots) is not int
            or not 1 <= service_slots <= total_slots - 1
        ):
            raise ValueError(
                "service_slots must be an int in [1, total_slots - 1]"
            )
        if (
            type(delay) is not int
            or type(max_delay) is not int
            or not 1 <= delay <= max_delay
        ):
            raise ValueError("invalid restart delay")
        if report_budget is not None and (
            type(report_budget) is not int
            or not 1 <= report_budget <= MAX_REPORT_BUDGET
        ):
            raise ValueError(
                "report_budget must be an int in [1, 1048576] or None"
            )

        self._service_argv = service_argv
        self._total_slots = total_slots
        self._service_slots = service_slots
        self._regular_slots = total_slots - service_slots
        self._base, self._cap = delay, max_delay
        self._report_budget = report_budget

        self._service_proc: Optional[subprocess.Popen] = None
        self._delay = delay
        self._next_start: Optional[int] = None
        self._last_failure: Optional[str] = None

        self._jobs: Dict[int, _HostJob] = {}
        self._queued: List[_HostJob] = []
        self._running: List[_HostJob] = []
        self._job_seq = 0
        self._dispatch_seq = 0
        self._last_tick: Optional[int] = None
        self._closed = False

    # ------------------------------------------------------------------
    # Validation and admission
    # ------------------------------------------------------------------

    def _validate_tick(self, now):
        if (
            type(now) is not int
            or now < 0
            or (self._last_tick is not None and now < self._last_tick)
        ):
            raise ValueError("ticks must be nonnegative and monotone")
        self._last_tick = now

    def submit(
        self,
        argv,
        *,
        slots,
        max_ticks,
        interruptible=False,
        report_limit=None,
        report_discardable=False,
    ):
        if self._closed:
            raise RuntimeError("supervisor is closed")
        _validate_host_argv(argv)
        if type(slots) is not int or not 1 <= slots <= self._total_slots:
            raise ValueError(
                "slots must be an int in [1, total_slots]"
            )
        if type(max_ticks) is not int or not 1 <= max_ticks <= 10000:
            raise ValueError("max_ticks must be an int in [1, 10000]")
        if type(interruptible) is not bool:
            raise ValueError("interruptible must be a bool")
        if report_limit is not None:
            if self._report_budget is None:
                raise ValueError(
                    "report_limit requires an enabled report_budget"
                )
            if (
                type(report_limit) is not int
                or not 1 <= report_limit <= self._report_budget
            ):
                raise ValueError(
                    "report_limit must be an int in [1, report_budget]"
                )
        if type(report_discardable) is not bool:
            raise ValueError("report_discardable must be a bool")
        if report_discardable and report_limit is None:
            raise ValueError(
                "report_discardable is only allowed for capturing jobs"
            )
        if len(self._jobs) >= self.MAX_JOBS:
            raise OverflowError("too many outstanding jobs")

        self._job_seq += 1
        job_id = self._job_seq
        self._jobs[job_id] = _HostJob(
            job_id,
            argv,
            slots,
            max_ticks,
            interruptible,
            report_limit=report_limit,
            report_discardable=report_discardable,
        )
        self._queued.append(self._jobs[job_id])
        return job_id

    # ------------------------------------------------------------------
    # Reconciliation
    # ------------------------------------------------------------------

    def reconcile(self, now):
        if self._closed:
            raise RuntimeError("supervisor is closed")
        self._validate_tick(now)

        # 0. Keep every captured stream moving even while the caller is
        #    only advancing ticks: a diagnostic must never block on a full
        #    pipe, regardless of overflow or result pickup.
        self._pump_captures()

        # 1. Observe the supervised service's single-process lifecycle.
        if self._service_proc is not None:
            code = self._service_proc.poll()
            if code is not None:
                # Any unplanned exit, even exit code 0, enters backoff.
                self._service_proc = None
                self._record_service_failure("exit", now)

        # 2. Settle running jobs: natural exits win over own deadlines.
        for job in list(self._running):
            code = job.proc.poll()
            if code is not None:
                self._finish(job, "exited", code)
            elif now >= job.deadline:
                code = _reap_child(job.proc)
                self._finish(job, "timeout", code)

        # 3. The service starts ahead of any new dispatch when it is due.
        if self._service_due(now):
            self._ensure_service_capacity()
            self._start_service(now)

        # 4. Keep dispatching while any queued job is currently eligible.
        #    A non-eligible head of queue must not block later jobs.
        while self._dispatch_one(now):
            pass

        return self._status()

    def _service_due(self, now):
        if self._service_proc is not None:
            return False
        return self._next_start is None or now >= self._next_start

    def _record_service_failure(self, reason, now):
        self._last_failure = reason
        self._next_start = now + self._delay
        self._delay = min(self._delay * 2, self._cap)

    def _start_service(self, now):
        # Admission check first: every actual start stays within capacity.
        if self._used_slots() + self._service_slots > self._total_slots:
            # Defensive: the admission rules guarantee reclaiming borrowers
            # always makes room before the service is due again.
            return
        try:
            proc = subprocess.Popen(
                self._service_argv, stdin=subprocess.DEVNULL
            )
        except OSError:
            self._record_service_failure("start_error", now)
            return
        self._service_proc = proc
        self._next_start = None

    def _used_slots(self):
        # Every unreaped direct child, including an exited-but-unreaped one,
        # counts at its launch cost.  All observed exits are reaped by poll(),
        # so every tracked process is still alive here.
        total = self._service_slots if self._service_proc is not None else 0
        for job in self._running:
            total += job.slots
        return total

    def _ensure_service_capacity(self):
        need = self._used_slots() + self._service_slots - self._total_slots
        if need <= 0:
            return
        # Only running, interruptible borrowers may be preempted, most
        # recently dispatched first.  Reclaiming one at a time stops as soon
        # as enough room exists, always before the new service process spawns.
        candidates = [
            job
            for job in self._running
            if job.borrowed and job.interruptible
        ]
        candidates.sort(key=lambda job: (job.dispatch_seq, job.job_id))
        while need > 0 and candidates:
            job = candidates.pop()
            code = _reap_child(job.proc)
            self._finish(job, "reclaimed", code)
            need -= job.slots

    def _dispatch_one(self, now):
        for index, job in enumerate(self._queued):
            if not self._admissible(job, now):
                continue

            # Process admission has passed.  A capturing job additionally
            # needs its full report reservation.  Only then may discardable,
            # already-complete evidence be dropped to make room for this
            # exact launch attempt; if room already exists, nothing is
            # dropped.
            if job.captures and not self._report_room_available(job):
                if not self._evict_for(job):
                    continue
                if not self._report_room_available(job):
                    continue

            if job.captures:
                popen_kwargs = dict(
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                )
            else:
                popen_kwargs = dict(stdin=subprocess.DEVNULL)
            try:
                proc = subprocess.Popen(job.argv, **popen_kwargs)
            except OSError:
                # A failed launch never occupies capacity and never blocks
                # other jobs in the same reconciliation pass.  Any bytes
                # evicted on its behalf stay discarded and are not restored.
                self._queued.pop(index)
                self._finish(job, "start_error", None)
                return True

            if job.captures:
                for stream in (proc.stdout, proc.stderr):
                    os.set_blocking(stream.fileno(), False)
                job.capture = _ReportCapture(job.report_limit)

            used = self._used_slots()
            self._queued.pop(index)
            job.proc = proc
            job.start_tick = now
            job.deadline = now + job.max_ticks
            # Borrowing status is fixed at launch and never recomputed.
            job.borrowed = used + job.slots > self._regular_slots
            self._dispatch_seq += 1
            job.dispatch_seq = self._dispatch_seq
            self._running.append(job)
            return True
        return False

    def _admissible(self, job, now):
        job_slots = sum(j.slots for j in self._running)
        if job_slots + job.slots <= self._regular_slots:
            # Fits inside the regular diagnostic budget: no borrowing.
            return True
        # Borrowing the service's reserve is allowed only while the service
        # is waiting out a backoff and the machine still has room.
        if self._service_proc is not None or self._next_start is None:
            return False
        used = self._used_slots()
        if used + job.slots > self._total_slots:
            return False
        if not job.interruptible:
            # A non-interruptible borrower must finish by the restart tick.
            if now + job.max_ticks > self._next_start:
                return False
        return True

    # ------------------------------------------------------------------
    # Report budget accounting
    # ------------------------------------------------------------------

    def _report_reserved(self):
        # A running capture reserves its whole limit from launch until both
        # streams are settled (which happens inside _finish).
        return sum(
            job.report_limit for job in self._running if job.captures
        )

    def _report_retained(self):
        # Terminal, unclaimed, complete evidence occupies its actual bytes.
        # Overflow/error/evicted/not-started reports retain nothing.
        total = 0
        for job in self._jobs.values():
            if (
                job.result is not None
                and job.result.report_state == "complete"
            ):
                total += len(job.result.stdout) + len(job.result.stderr)
        return total

    def _report_room_available(self, job):
        if self._report_budget is None:
            return True
        used = self._report_reserved() + self._report_retained()
        return used + job.report_limit <= self._report_budget

    def _evict_for(self, job):
        """Drop discardable complete evidence so ``job`` can be reserved.

        Only finished jobs whose evidence is explicitly discardable are
        eligible; running jobs and must-keep evidence are never touched.
        Nothing is discarded unless the total reclaimable bytes really make
        this job's reservation possible; eviction never removes the result
        record or its process outcome.
        """
        candidates = [
            other
            for other in self._jobs.values()
            if other is not job
            and other.result is not None
            and other.report_discardable
            and other.result.report_state == "complete"
            and len(other.result.stdout) + len(other.result.stderr) > 0
        ]
        used = self._report_reserved() + self._report_retained()
        shortage = used + job.report_limit - self._report_budget
        # shortage > 0 because the caller only evicts when no room exists.
        reclaimable = sum(
            len(other.result.stdout) + len(other.result.stderr)
            for other in candidates
        )
        if reclaimable < shortage:
            return False
        # Oldest evidence first; each eviction is one whole report, stopping
        # as soon as the reservation fits.
        candidates.sort(key=lambda other: other.job_id)
        for other in candidates:
            if self._report_room_available(job):
                break
            other.result = JobResult(
                other.result.outcome,
                other.result.returncode,
                "evicted",
                None,
                None,
            )
        return True

    def _pump_captures(self):
        """Non-blocking drain pass over every running capture."""
        for job in self._running:
            capture = job.capture
            if capture is not None:
                capture.drain(
                    job.proc.stdout.fileno(), job.proc.stderr.fileno()
                )

    def _finish(self, job, outcome, returncode):
        if job.captures:
            if outcome == "start_error":
                # The process never started: distinguish this from a real
                # capture I/O failure.
                job.result = JobResult(
                    outcome, returncode, "not_started", None, None
                )
            else:
                # The child has already been reaped (natural exit via poll,
                # or an explicit terminate/kill).  Settle both streams to
                # EOF before publishing any evidence, so an exited-but-not-
                # fully-drained report is never handed out as complete.
                capture = job.capture
                capture.settle(job.proc)
                state, out, err = capture.finalize()
                job.capture = None
                self._close_capture_pipes(job.proc)
                job.result = JobResult(
                    outcome, returncode, state, out, err
                )
        else:
            job.result = JobResult(outcome, returncode)
        if job in self._running:
            self._running.remove(job)
        # A start_error job was never running and never occupied capacity.

    @staticmethod
    def _close_capture_pipes(proc):
        for stream in (proc.stdout, proc.stderr):
            if stream is not None:
                try:
                    stream.close()
                except OSError:
                    pass

    # ------------------------------------------------------------------
    # Results, views and lifecycle
    # ------------------------------------------------------------------

    def take_result(self, job_id):
        if type(job_id) is not int or job_id <= 0:
            return None
        job = self._jobs.get(job_id)
        if job is None or job.result is None:
            return None
        result = job.result
        # Removing the record releases whatever evidence bytes or
        # reservation it occupied; no new job is started here.
        del self._jobs[job_id]
        return result

    def _status(self):
        return HostStatus(
            service_pid=(
                self._service_proc.pid
                if self._service_proc is not None
                else None
            ),
            service_next_start=self._next_start,
            service_last_failure=self._last_failure,
            queued=tuple(job.job_id for job in self._queued),
            running=tuple(
                RunningJob(
                    job.job_id,
                    job.proc.pid,
                    job.slots,
                    job.deadline,
                )
                for job in self._running
            ),
        )

    def close(self):
        if self._closed:
            return
        self._closed = True
        if self._service_proc is not None:
            _reap_child(self._service_proc)
            self._service_proc = None
        for job in list(self._running):
            _reap_child(job.proc)
            if job.capture is not None:
                # Best-effort drain so close cannot hang; all captured data
                # and reservations are released with the records below.
                job.capture.settle(job.proc)
                job.capture = None
                self._close_capture_pipes(job.proc)
        self._queued.clear()
        self._running.clear()
        self._jobs.clear()
        self._next_start = None
        self._last_failure = None

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()
