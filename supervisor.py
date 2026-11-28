"""Explicit reconciliation of one owned service process."""

from dataclasses import dataclass
import errno
import fcntl
import os
import select
import selectors
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import uuid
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


# ----------------------------------------------------------------------
# Offline maintenance coordination
#
# All coordination lives in a few files directly under the caller-provided
# root and uses advisory ``flock`` locks, so the kernel releases every claim
# the moment the last process holding it exits or is killed.  There is no
# lease timeout, no stale-lock cleanup and no background server:
#
#   gate    - held for the few milliseconds a coordinator mutates state
#   service - held by the service manager and inherited by the real payload
#             for as long as that payload runs; it is the sole marker of a
#             service that is entitled to access the data
#   window  - held by the one offline maintenance window currently inside
#   request - renamed into place atomically while a maintenance round is
#             outstanding, unlinked only when that round is settled
#
# The service manager is a tiny trusted helper that starts the caller's
# payload with the service lock descriptor inherited, waits for it and
# exits.  If a controller is killed, the helper and the payload keep the
# lock, so a maintenance window still cannot enter and another controller
# still cannot start a second payload.
# ----------------------------------------------------------------------

_LOCK_GATE = "gate"
_LOCK_SERVICE = "service"
_LOCK_WINDOW = "window"
_LOCK_REQUEST = "request"
_LOCK_PREFIX = ".supervisor-maintenance-"


def _helper_main():
    """Entry point run inside the substituted helper process."""
    lock_fd = int(os.environ["SUPERVISOR_LOCK_FD"])
    ready_fd = int(os.environ["SUPERVISOR_READY_FD"])
    argv = sys.argv[1:]

    def say(text):
        try:
            os.write(ready_fd, text.encode("ascii"))
        except OSError:
            pass

    try:
        proc = subprocess.Popen(
            argv, stdin=subprocess.DEVNULL, pass_fds=(lock_fd,)
        )
    except OSError as exc:
        number = exc.errno if exc.errno is not None else 5
        say("error %d\n" % number)
        raise SystemExit(0)
    say("ready %d\n" % proc.pid)
    code = proc.wait()
    # The payload is reaped: release run eligibility at once, before the
    # status report.  From here on a maintenance window may enter without
    # waiting for this helper to finish exiting.
    try:
        os.close(lock_fd)
    except OSError:
        pass
    say("status %d\n" % code)
    raise SystemExit(0)


def _process_alive(pid):
    """Best-effort liveness for a process we may not be able to wait on.

    A zombie has already exited (its inherited descriptors are released) and
    must count as gone; otherwise a helper killed just before its payload
    would leave the controller waiting on a process that no longer runs.
    """
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return True
    try:
        with open("/proc/%d/stat" % pid, "rb") as handle:
            fields = handle.read().rsplit(b")", 1)[-1].split()
        if fields and fields[0] == b"Z":
            return False
    except OSError:
        pass
    return True


def _validate_maintenance_root(root):
    """Normalize and validate an existing absolute maintenance root."""
    if type(root) is not str or not root or not os.path.isabs(root):
        raise ValueError("maintenance root must be an absolute string path")
    norm = os.path.normpath(root)
    if not os.path.isdir(norm):
        raise ValueError("maintenance root must be an existing directory")
    return norm


def _lock_path(root, name):
    return os.path.join(root, _LOCK_PREFIX + name)


def _open_lock_file(path):
    return os.open(path, os.O_RDWR | os.O_CREAT, 0o600)


def _flock_blocking(fd):
    fcntl.flock(fd, fcntl.LOCK_EX)


def _flock_try(fd):
    """Try to take the exclusive lock.

    Returns True only when this fd now holds it, False when another holder
    exists.  Any other coordination error propagates: callers must fail
    closed rather than treat a broken lock probe as a free slot.
    """
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return True
    except BlockingIOError:
        return False


def _read_request(root):
    """Return ``("pending", ticket)`` or ``(None, None)``.

    Unreadable or malformed request state fails closed: it is reported as an
    outstanding request so no participant treats coordination I/O trouble as
    permission to run.
    """
    try:
        with open(_lock_path(root, _LOCK_REQUEST), "rb") as handle:
            raw = handle.read(256)
    except FileNotFoundError:
        return None, None
    except OSError:
        # Coordination I/O trouble must fail closed: report an outstanding
        # request so no participant treats it as permission to run.
        return "pending", None
    text = raw.decode("ascii", "replace").strip()
    return "pending", (text or None)


def _write_request(root, ticket):
    path = _lock_path(root, _LOCK_REQUEST)
    temp = "%s.tmp-%s" % (path, uuid.uuid4().hex)
    fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        os.write(fd, (ticket + "\n").encode("ascii"))
        os.fsync(fd)
    finally:
        os.close(fd)
    try:
        os.replace(temp, path)
    except BaseException:
        try:
            os.unlink(temp)
        except OSError:
            pass
        raise


def _settle_request(root, ticket):
    """Unlink our request under the gate, only if it is still the same one."""
    gate = _open_lock_file(_lock_path(root, _LOCK_GATE))
    try:
        _flock_blocking(gate)
        state, current = _read_request(root)
        if state == "pending" and current is not None:
            # A missing/odd ticket still belongs to this root; only settle
            # when the recorded ticket is ours.
            if current == ticket:
                os.unlink(_lock_path(root, _LOCK_REQUEST))
    finally:
        os.close(gate)


def _window_live_locked(root):
    """Check (while the caller holds the gate) whether a window is inside."""
    fd = _open_lock_file(_lock_path(root, _LOCK_WINDOW))
    try:
        if _flock_try(fd):
            # Nobody holds it; closing releases our momentary probe.
            return False
        return True
    finally:
        os.close(fd)


def request_maintenance(root):
    """Register (or re-observe) one outstanding maintenance round.

    Returns the non-empty ticket for the current round.  Registration does
    not wait for, or kill, any service.  A request survives controller exit,
    controller kill and newly constructed supervisors; it ends only when a
    maintenance window that owns the current ticket completes and exits.
    """
    root = _validate_maintenance_root(root)
    gate = _open_lock_file(_lock_path(root, _LOCK_GATE))
    try:
        _flock_blocking(gate)
        state, ticket = _read_request(root)
        if state == "pending" and ticket is not None:
            return ticket
        ticket = uuid.uuid4().hex
        _write_request(root, ticket)
        return ticket
    finally:
        os.close(gate)


class MaintenanceWindow:
    """One offline-maintenance holding of a root.

    Enter through :func:`maintenance_window`.  ``complete()`` records the
    intent to finish; the outstanding request itself ends only when this
    window exits normally afterwards.  Any other exit discards only this
    holding and leaves the request (and its ticket) for a successor.
    """

    __slots__ = ("_root", "_ticket", "_state_fd", "_state", "_exited")

    def __init__(self, root, ticket, state_fd):
        self._root = root
        self._ticket = ticket
        self._state_fd = state_fd
        self._state = "held"
        self._exited = False

    @property
    def ticket(self):
        return self._ticket

    def complete(self):
        if self._exited or self._state != "held":
            raise RuntimeError("this maintenance window is no longer open")
        self._state = "complete"

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        was_complete = self._state == "complete"
        self._state = "closed"
        already_exited = self._exited
        self._exited = True
        try:
            if exc_type is None and was_complete and not already_exited:
                # A coordination I/O failure propagates without pretending
                # the round ended; the request stays and keeps the service
                # blocked for a later window to settle.
                _settle_request(self._root, self._ticket)
        finally:
            if not already_exited:
                try:
                    os.close(self._state_fd)
                except OSError:
                    pass
        return False


def maintenance_window(root, ticket):
    """Enter the single offline window for ``root`` and ``ticket``.

    Unknown, stale or non-current tickets raise ``ValueError``.  A current
    ticket still blocked by a service holding run eligibility, or by another
    maintenance window, raises ``BlockingIOError`` without queueing or
    consuming the ticket.
    """
    root = _validate_maintenance_root(root)
    gate = _open_lock_file(_lock_path(root, _LOCK_GATE))
    state_fd = None
    try:
        _flock_blocking(gate)
        state, current = _read_request(root)
        if state != "pending" or current is None or ticket != current:
            raise ValueError("not the current maintenance ticket")
        state_fd = _open_lock_file(_lock_path(root, _LOCK_WINDOW))
        if not _flock_try(state_fd):
            raise BlockingIOError("another maintenance window is open")
        service_fd = _open_lock_file(_lock_path(root, _LOCK_SERVICE))
        try:
            if not _flock_try(service_fd):
                raise BlockingIOError(
                    "a service still holds run eligibility"
                )
        finally:
            os.close(service_fd)
        window = MaintenanceWindow(root, ticket, state_fd)
        state_fd = None
        return window
    finally:
        if state_fd is not None:
            os.close(state_fd)
        os.close(gate)


class _MaintenanceBusy(Exception):
    """A maintenance round or another service claimed the root first."""


class _ServiceGrant:
    """A running payload plus the helper that holds its eligibility lock."""

    __slots__ = (
        "owner",
        "payload_pid",
        "ready_fd",
        "_buffer",
        "status",
        "eof",
    )

    def __init__(self, owner, payload_pid, ready_fd):
        self.owner = owner
        self.payload_pid = payload_pid
        self.ready_fd = ready_fd
        self._buffer = b""
        self.status = None
        self.eof = False

    def close_pipe(self):
        if self.ready_fd is not None:
            try:
                os.close(self.ready_fd)
            except OSError:
                pass
            self.ready_fd = None

    def read_status(self, timeout=5.0):
        """Read the payload exit status the helper reports after waiting.

        Returns the exit code, or ``None`` if the report has not arrived.
        On pipe EOF without a status line the helper died first; the caller
        may then probe the payload process itself, which is never ours to
        reap and so must not be ``wait()``-ed.
        """
        if self.status is not None:
            return self.status
        if self.ready_fd is None:
            return None
        deadline = time.monotonic() + timeout
        while True:
            while b"\n" in self._buffer:
                line, self._buffer = self._buffer.split(b"\n", 1)
                parts = line.split()
                if len(parts) == 2 and parts[0] == b"status":
                    try:
                        self.status = int(parts[1])
                    except ValueError:
                        continue
                    return self.status
            if self.eof:
                return None
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            try:
                ready, _, _ = select.select(
                    [self.ready_fd], [], [], remaining
                )
            except OSError:
                self.eof = True
                return None
            if not ready:
                return None
            try:
                chunk = os.read(self.ready_fd, 4096)
            except BlockingIOError:
                continue
            except OSError:
                self.eof = True
                return None
            if not chunk:
                self.eof = True
                return None
            self._buffer += chunk


def _read_ready_line(fd, timeout=5.0):
    """Read one line from the helper's ready pipe.

    Returns ``(line, complete, remainder)``.  The remainder holds any bytes
    that arrived after the newline in the same read (for example a payload
    that exited immediately, whose status line followed "ready").
    """
    buffer = b""
    deadline = time.monotonic() + timeout
    while b"\n" not in buffer:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return buffer, False, b""
        try:
            ready, _, _ = select.select([fd], [], [], remaining)
        except OSError:
            return buffer, False, b""
        if not ready:
            return buffer, False, b""
        try:
            chunk = os.read(fd, 4096)
        except BlockingIOError:
            continue
        except OSError:
            return buffer, False, b""
        if not chunk:
            return buffer, False, b""
        buffer += chunk
    line, remainder = buffer.split(b"\n", 1)
    return line, True, remainder


def _oserror_from_errno(number, filename=None):
    if number == errno.ENOENT:
        return FileNotFoundError(number, os.strerror(number), filename)
    if number == errno.EACCES:
        return PermissionError(number, os.strerror(number), filename)
    return OSError(number, os.strerror(number), filename)


class Supervisor:
    MAX_LEASES = 1024
    MAX_ARGV_ITEMS = 64
    MAX_ARGV_UTF8 = 16 * 1024

    def __init__(
        self,
        *,
        rolling: bool = False,
        maintenance_root=None,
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

        # Optional offline-maintenance coordination.  ``_maintenance`` is the
        # normalized root path; ``_service_grant`` holds this instance's
        # read-eligibility and the helper that keeps it alive across a
        # controller kill; ``_maintenance_since`` suppresses backoff while a
        # request is outstanding.
        self._maintenance: Optional[str] = None
        self._service_grant: Optional[_ServiceGrant] = None
        self._maintenance_since = False
        self._exit_pending = False
        if maintenance_root is not None:
            if rolling:
                raise ValueError(
                    "maintenance_root cannot be combined with rolling mode"
                )
            self._maintenance = _validate_maintenance_root(maintenance_root)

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
        if self._maintenance is not None:
            self._drop_service_grant()
            return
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

    # ------------------------------------------------------------------
    # Maintenance mode (classic target, offline-maintenance coordination)
    # ------------------------------------------------------------------

    def _drop_service_grant(self):
        """Terminate our payload, reap it, free the inherited eligibility.

        When the helper is gone (for example killed together with an older
        controller), the payload is already orphaned and its exit cannot be
        reported, so a real liveness check stands in for the report.  Never
        free eligibility unless the payload is confirmed gone.  A planned
        stop does not consume the accidental-exit backoff clock.
        """
        grant = self._service_grant
        if grant is None:
            return True
        if grant.status is None:
            try:
                os.kill(grant.payload_pid, signal.SIGTERM)
            except OSError:
                pass
            status = grant.read_status(timeout=1.0)
            if status is None and not grant.eof:
                # The helper still runs: escalate and let it reap.
                try:
                    os.kill(grant.payload_pid, signal.SIGKILL)
                except OSError:
                    pass
                status = grant.read_status(timeout=5.0)
            elif status is None and grant.eof:
                self._await_payload_gone(grant, 5.0)
        if _process_alive(grant.payload_pid):
            return False
        helper = self._child
        if helper is not None:
            try:
                helper.wait(timeout=1)
            except subprocess.TimeoutExpired:
                pass
        grant.close_pipe()
        self._service_grant = None
        self._child = None
        if grant.status is not None:
            self._last_exit = grant.status
        return True

    def _await_payload_gone(self, grant, timeout):
        deadline = time.monotonic() + timeout
        while _process_alive(grant.payload_pid):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            time.sleep(min(0.01, remaining))
        return True

    def _acquire_spawn_lock(self):
        """Return an exclusively held service-lock fd, or ``None``.

        The check for an outstanding request / live window and the taking
        of run eligibility happen under the same gate, so a request that is
        registered before this call can never be bypassed by a start.  A
        start that wins the race owns eligibility and its payload is then
        protected by the service lock until it really exits.
        """
        root = self._maintenance
        gate = _open_lock_file(_lock_path(root, _LOCK_GATE))
        try:
            _flock_blocking(gate)
            state, _ticket = _read_request(root)
            if state == "pending" or _window_live_locked(root):
                return None
            service_fd = _open_lock_file(_lock_path(root, _LOCK_SERVICE))
            if not _flock_try(service_fd):
                os.close(service_fd)
                return None
            return service_fd
        finally:
            os.close(gate)

    def _spawn_maintenance_service(self, argv):
        """Start the helper (which starts the payload) owning eligibility.

        Raises the same ``OSError`` a direct ``Popen`` would for a payload
        that cannot execute, leaving no grant, lock or helper behind.  If a
        maintenance request or window appeared first, raises the private
        ``_MaintenanceBusy`` instead of starting a second service.
        """
        service_fd = self._acquire_spawn_lock()
        if service_fd is None:
            raise _MaintenanceBusy()
        return self._start_helper_with_lock(service_fd, argv)

    def _start_helper_with_lock(self, service_fd, argv):
        ready_r = ready_w = None
        try:
            ready_r, ready_w = os.pipe()
            env = dict(os.environ)
            env["SUPERVISOR_LOCK_FD"] = str(service_fd)
            env["SUPERVISOR_READY_FD"] = str(ready_w)
            # ``-I`` isolates the helper from environment/site customisation;
            # the module location is therefore embedded explicitly.
            module_dir = os.path.dirname(os.path.abspath(__file__))
            helper_argv = (
                sys.executable,
                "-I",
                "-c",
                "import sys; sys.path.insert(0, %r); "
                "import supervisor; supervisor._helper_main()"
                % (module_dir,),
                *argv,
            )
            try:
                proc = subprocess.Popen(
                    helper_argv,
                    stdin=subprocess.DEVNULL,
                    env=env,
                    pass_fds=(service_fd, ready_w),
                )
            except OSError:
                os.close(service_fd)
                raise
            os.close(ready_w)
            ready_w = None
            os.close(service_fd)
            service_fd = None

            line, complete, remainder = _read_ready_line(ready_r)
            words = line.split()
            if complete and len(words) == 2 and words[0] == b"ready":
                try:
                    payload_pid = int(words[1])
                except ValueError:
                    payload_pid = None
                if payload_pid is not None:
                    grant = _ServiceGrant(self, payload_pid, ready_r)
                    grant._buffer = remainder
                    ready_r = None
                    self._service_grant = grant
                    self._child = proc
                    return grant
                self._reap_helper(proc)
                raise OSError(errno.EIO, "helper reported a bad pid")
            if complete and len(words) == 2 and words[0] == b"error":
                try:
                    number = int(words[1])
                except ValueError:
                    number = errno.EIO
                self._reap_helper(proc)
                raise _oserror_from_errno(number, argv[0])
            # The helper died before reporting; deterministically a start
            # failure.  Never leave run eligibility held by our dead helper.
            self._reap_helper(proc)
            raise OSError(errno.EIO, "service helper failed to start")
        except BaseException:
            for fd in (ready_r, ready_w, service_fd):
                if fd is not None:
                    try:
                        os.close(fd)
                    except OSError:
                        pass
            raise

    @staticmethod
    def _reap_helper(proc):
        try:
            proc.wait(timeout=1)
        except subprocess.TimeoutExpired:
            proc.kill()
            try:
                proc.wait(timeout=1)
            except subprocess.TimeoutExpired:
                pass

    def _read_maintenance_state(self):
        """Snapshot under the gate: (pending, ticket, window_live, service_live).

        Every probe opens its own descriptor, so merely observing never
        keeps a lock alive.  Unreadable request state fails closed (pending);
        a lock-probe I/O error propagates as ``OSError`` and a caller must
        treat it as a blocking condition, never as a free root.
        """
        root = self._maintenance
        gate = _open_lock_file(_lock_path(root, _LOCK_GATE))
        try:
            _flock_blocking(gate)
            state, ticket = _read_request(root)
            window_live = _window_live_locked(root)
            service_fd = _open_lock_file(_lock_path(root, _LOCK_SERVICE))
            try:
                service_live = not _flock_try(service_fd)
            finally:
                os.close(service_fd)
        finally:
            os.close(gate)
        return state == "pending", ticket, window_live, service_live

    def _observe_owned_service(self, now):
        """Reap our payload if it really exited; return True when gone.

        Only the actual exit boundary releases our grant and the run
        eligibility it inherited.  Normally that is the helper's post-wait
        status report.  If the helper itself died without reporting, a real
        ``kill(pid, 0)`` liveness check on the payload -- never a guess or a
        timer -- decides whether eligibility is still genuinely held.
        """
        grant = self._service_grant
        if grant is None:
            return True
        status = grant.read_status(timeout=0.05)
        if status is None and grant.eof:
            # The helper vanished; look at the payload it was told to run.
            if _process_alive(grant.payload_pid):
                return False
            status = None
        if status is None and not grant.eof:
            return False
        helper = self._child
        if helper is not None:
            try:
                helper.wait(timeout=1)
            except subprocess.TimeoutExpired:
                pass
        self._service_grant = None
        self._child = None
        if status is not None:
            self._last_exit = status
        grant.close_pipe()
        return True

    def _exit_recovery(self, now):
        """Apply normal accidental-exit backoff unless maintenance was seen."""
        if not self._maintenance_since:
            self._next_start = now + self._delay
            self._delay = min(self._delay * 2, self._cap)
        self._maintenance_since = False

    def _reconcile_maintenance(self, now):
        try:
            pending, _ticket, window_live, service_live = (
                self._read_maintenance_state()
            )
        except OSError:
            # Coordination I/O trouble must not run or reap on a guess:
            # treat the root as blocked for this pass.
            return Status("maintenance", last_exit=self._last_exit)
        desired = self._desired

        if desired != self._running_spec:
            # A deliberately changed target is a planned switch: reap our
            # own payload and start the replacement from a clean slate.
            if self._service_grant is not None:
                self._drop_service_grant()
                self._observe_owned_service(now)
            self._running_spec = desired
            self._next_start = self._last_exit = None
            self._delay = self._base
            self._maintenance_since = False
            self._exit_pending = False
            try:
                pending, _ticket, window_live, service_live = (
                    self._read_maintenance_state()
                )
            except OSError:
                return Status("maintenance", last_exit=self._last_exit)

        if desired is None:
            self._observe_owned_service(now)
            self._drop_service_grant()
            self._maintenance_since = False
            self._next_start = None
            return Status("stopped", last_exit=self._last_exit)

        owns = self._service_grant is not None
        released = False
        if owns:
            # A helper whose payload has already exited frees eligibility
            # even before we observe the report; settle that first so our
            # own grant is not mistaken for a foreign holder below.
            alive = not self._observe_owned_service(now)
            released = not alive
        else:
            alive = False
        if owns and not alive:
            # A real accidental exit (possibly already observed by
            # wait_child) always starts the normal backoff exactly once.
            self._exit_recovery(now)
            self._exit_pending = False
            owns = False
            released = True
        elif self._exit_pending:
            # wait_child observed the exit between reconciles.
            self._exit_pending = False
            self._exit_recovery(now)
            released = True
        if released:
            # Our own lock is gone now; re-read so a stale "live" snapshot
            # cannot masquerade as a foreign holder.
            try:
                pending, _ticket, window_live, service_live = (
                    self._read_maintenance_state()
                )
            except OSError:
                return Status("maintenance", last_exit=self._last_exit)
        blocked = pending or window_live or (service_live and not owns)

        if blocked:
            if pending or window_live:
                # Seeing a maintenance round ends inherited failure backoff:
                # once the round settles, the next eligible reconciliation
                # starts immediately.
                self._maintenance_since = True
                self._next_start = None
                self._delay = self._base
            if self._service_grant is not None:
                # This instance's own payload must really exit and be reaped;
                # only that boundary releases run eligibility.
                self._drop_service_grant()
                self._observe_owned_service(now)
            phase = "maintenance" if pending or window_live else "occupied"
            return Status(phase, last_exit=self._last_exit)

        if owns:
            return Status(
                "running",
                pid=self._service_grant.payload_pid,
                last_exit=self._last_exit,
            )
        if self._next_start is not None and now < self._next_start:
            return Status(
                "backoff",
                next_start=self._next_start,
                last_exit=self._last_exit,
            )

        try:
            self._spawn_maintenance_service(desired)
        except _MaintenanceBusy:
            # A request or window won the race after our snapshot: do not
            # start; report the blocking state without starting a second
            # service.  Look again so the phase is accurate.
            try:
                pending, _ticket, window_live, service_live = (
                    self._read_maintenance_state()
                )
            except OSError:
                return Status("maintenance", last_exit=self._last_exit)
            if pending or window_live:
                self._maintenance_since = True
                self._next_start = None
                self._delay = self._base
            return Status(
                "maintenance"
                if pending or window_live
                else "occupied",
                last_exit=self._last_exit,
            )
        except OSError:
            # Match classic mode: a real start failure is reported to the
            # caller and leaves no run eligibility or grant behind.
            self._maintenance_since = False
            raise
        self._next_start = None
        self._maintenance_since = False
        return Status(
            "running",
            pid=self._service_grant.payload_pid,
            last_exit=self._last_exit,
        )

    def _wait_child_maintenance(self, timeout):
        grant = self._service_grant
        if grant is None:
            raise RuntimeError("no owned child")
        deadline = time.monotonic() + timeout
        while True:
            status = grant.read_status(timeout=0.05)
            if status is not None or grant.eof:
                if status is None and _process_alive(grant.payload_pid):
                    # The helper died but the payload still runs; we cannot
                    # wait for it as our own child.  Leave the grant for a
                    # later reconcile to observe.
                    raise RuntimeError("cannot observe the owned child exit")
                helper = self._child
                if helper is not None:
                    try:
                        helper.wait(timeout=1)
                    except subprocess.TimeoutExpired:
                        pass
                self._service_grant = None
                self._child = None
                if status is not None:
                    self._last_exit = status
                grant.close_pipe()
                # Remember that an exit was observed so the next reconcile
                # applies the ordinary restart clock exactly once.
                self._exit_pending = True
                if status is None:
                    raise RuntimeError("cannot observe the owned child exit")
                return status
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise subprocess.TimeoutExpired(
                    "supervised maintenance child", timeout
                )
            time.sleep(min(0.01, remaining))

    def reconcile(self, now):
        self._validate_tick(now)
        if not self._rolling:
            return self._reconcile_classic(now)
        return self._reconcile_rolling(now)

    def _reconcile_classic(self, now):
        if self._maintenance is not None:
            return self._reconcile_maintenance(now)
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
            if self._maintenance is not None:
                return self._wait_child_maintenance(timeout)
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
            try:
                self.target(None)
                self.reconcile(
                    0 if self._last_tick is None else self._last_tick
                )
            finally:
                self._drop_service_grant()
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


class BatchResult(NamedTuple):
    """The once-available terminal outcome of a whole batch.

    ``members`` holds one ordinary two-field :class:`JobResult` per member
    in submission order; it is ``None`` for ``outcome="prepare_failed"``.
    """

    outcome: str
    members: Optional[Tuple[JobResult, ...]]


class BatchStatus(NamedTuple):
    """Read-only reconciliation view of one batch.

    ``pids`` has one entry per member in submission order; a position that
    has no unreaped process (queued, failed to start, already reaped) is
    ``None``.  ``retry_at`` is set only while waiting to retry preparation,
    and ``failure`` carries the most recent preparation failure reason.
    """

    phase: str
    pids: Tuple[Optional[int], ...]
    retry_at: Optional[int]
    failure: Optional[str]


class _BatchMember:
    __slots__ = (
        "argv",
        "slots",
        "proc",
        "start_tick",
        "deadline",
        "ready_path",
        "ready_tick",
        "result",
    )

    def __init__(self, argv, slots, ready_path):
        self.argv = argv
        self.slots = slots
        self.proc: Optional[subprocess.Popen] = None
        self.start_tick: Optional[int] = None
        self.deadline: Optional[int] = None
        self.ready_path = ready_path
        # Tick at which a reconcile first confirmed this launch's readiness;
        # reset for every fresh launch, kept for a retained member.
        self.ready_tick: Optional[int] = None
        self.result: Optional[JobResult] = None


class _Batch:
    __slots__ = (
        "batch_id",
        "members",
        "prepare_timeout",
        "retry_delay",
        "max_ticks",
        "phase",
        "go_path",
        "round",
        "round_deadline",
        "retry_at",
        "failure",
        "result",
        "control_dir",
    )

    def __init__(
        self,
        batch_id,
        members,
        prepare_timeout,
        retry_delay,
        max_ticks,
    ):
        self.batch_id = batch_id
        self.members = members
        self.prepare_timeout = prepare_timeout
        self.retry_delay = retry_delay
        self.max_ticks = max_ticks
        self.phase = "queued"
        # One path shared by every member and every preparation round of
        # this batch, never by another batch.
        self.go_path: Optional[str] = None
        self.round = 0
        self.round_deadline: Optional[int] = None
        self.retry_at: Optional[int] = None
        self.failure: Optional[str] = None
        self.result: Optional[BatchResult] = None
        self.control_dir: Optional[str] = None

    @property
    def total_slots(self):
        return sum(member.slots for member in self.members)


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
    # On a failed first preparation round, keep members that are still
    # alive and were confirmed ready before that round's deadline, so the
    # retry only has to prepare the missing ones.  A subclass may set this
    # to False to reap every member instead and give the machine back.
    KEEP_READY_ON_FAILURE = True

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
        self._batches: Dict[int, _Batch] = {}
        self._active_batch: Optional[_Batch] = None
        # One submission-order queue and one never-reused ID sequence are
        # shared by ordinary jobs and batches.
        self._queue: List[object] = []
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
        if len(self._jobs) + self._batch_member_records() >= self.MAX_JOBS:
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
        self._queue.append(self._jobs[job_id])
        return job_id

    def submit_batch(
        self,
        members,
        *,
        prepare_timeout,
        retry_delay,
        max_ticks,
    ):
        """Enqueue one batch of coordinated diagnostics and return its id.

        ``members`` is a tuple of 2 to 8 ``(argv, slots)`` pairs in result
        order.  Every member is launched with its own
        ``SUPERVISOR_BATCH_READY`` path and the batch-wide
        ``SUPERVISOR_BATCH_GO`` path; only one shared GO signal is ever
        created, once all members are confirmed ready in the same
        reconciliation.  Batch and ordinary job ids share one never-reused
        sequence; members have no individually claimable id.
        """
        if self._closed:
            raise RuntimeError("supervisor is closed")
        if type(members) is not tuple or not 2 <= len(members) <= 8:
            raise ValueError(
                "members must be a tuple of 2 to 8 (argv, slots) pairs"
            )
        checked = []
        total_slots = 0
        for member in members:
            if type(member) is not tuple or len(member) != 2:
                raise ValueError("each member must be an (argv, slots) pair")
            argv, slots = member
            _validate_host_argv(argv)
            if type(slots) is not int or not 1 <= slots <= self._total_slots:
                raise ValueError(
                    "member slots must be an int in [1, total_slots]"
                )
            total_slots += slots
            checked.append((argv, slots))
        for name, value in (
            ("prepare_timeout", prepare_timeout),
            ("retry_delay", retry_delay),
            ("max_ticks", max_ticks),
        ):
            if type(value) is not int or not 1 <= value <= 10000:
                raise ValueError(
                    "%s must be an int in [1, 10000]" % name
                )
        if total_slots > self._regular_slots:
            raise ValueError(
                "batch slots must fit the regular diagnostic budget"
            )
        if len(self._jobs) + self._batch_member_records() + len(checked) > (
            self.MAX_JOBS
        ):
            raise OverflowError("too many outstanding jobs")

        self._job_seq += 1
        batch_id = self._job_seq
        batch_members = [
            _BatchMember(argv, slots, None) for argv, slots in checked
        ]
        batch = _Batch(
            batch_id,
            batch_members,
            prepare_timeout,
            retry_delay,
            max_ticks,
        )
        self._batches[batch_id] = batch
        self._queue.append(batch)
        return batch_id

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

        # 2. Settle running jobs and released batch members: natural exits
        #    win over their own deadlines.
        for job in list(self._running):
            code = job.proc.poll()
            if code is not None:
                self._finish(job, "exited", code)
            elif now >= job.deadline:
                code = _reap_child(job.proc)
                self._finish(job, "timeout", code)
        self._settle_batch_members(now)

        # 3. The service starts ahead of any new dispatch when it is due.
        if self._service_due(now):
            self._ensure_service_capacity()
            self._start_service(now)

        # 4. Keep dispatching batch preparation rounds and ordinary jobs in
        #    one submission-order pass, so any work still eligible on this
        #    tick starts now.  A head that is not eligible blocks nothing
        #    behind it.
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
        # so every tracked process is still alive here.  Batch members count
        # from their actual spawn until they are reaped, whether they are
        # preparing, waiting to retry or already released.
        total = self._service_slots if self._service_proc is not None else 0
        for job in self._running:
            total += job.slots
        for batch in self._batches.values():
            for member in batch.members:
                if member.proc is not None:
                    total += member.slots
        return total

    def _diagnostic_slots(self):
        # Slots held by every started, unreaped diagnostic process: ordinary
        # jobs and batch members alike.  The service's own reserved slots are
        # not part of the regular diagnostic budget.
        total = sum(job.slots for job in self._running)
        for batch in self._batches.values():
            total += self._batch_process_slots(batch)
        return total

    def _batch_process_slots(self, batch):
        return sum(
            member.slots for member in batch.members if member.proc is not None
        )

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
        """Start at most one eligible record, in queue submission order.

        Jobs and batches share one queue.  A record that cannot start now
        blocks nothing later; the whole loop keeps going until no record is
        currently eligible.
        """
        for record in self._queue:
            if isinstance(record, _Batch):
                if not self._batch_can_start(record, now):
                    continue
                if self._start_batch_round(record, now):
                    return True
                continue

            job = record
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
                self._remove_from_queues(job)
                self._finish(job, "start_error", None)
                return True

            if job.captures:
                for stream in (proc.stdout, proc.stderr):
                    os.set_blocking(stream.fileno(), False)
                job.capture = _ReportCapture(job.report_limit)

            used = self._used_slots()
            self._remove_from_queues(job)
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

    def _remove_from_queues(self, record):
        if record in self._queued:
            self._queued.remove(record)
        if record in self._queue:
            self._queue.remove(record)

    def _admissible(self, job, now):
        # Batch members occupy the regular diagnostic budget while they are
        # preparing, waiting to retry or released, so an ordinary job must
        # count them exactly like other running jobs.
        job_slots = self._diagnostic_slots()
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
    # Batched diagnostics: prepare together, then release together
    # ------------------------------------------------------------------

    def _batch_member_records(self):
        # A batch occupies one record per member from submission until its
        # result record is taken, matching the ordinary 64-record cap.
        return sum(len(batch.members) for batch in self._batches.values())

    def _batch_can_start(self, batch, now):
        """Whether this batch may begin (or continue) a preparation round.

        Only a queued batch, or a retry-wait batch whose retry tick has
        arrived, may begin a round.  At most one batch is preparing or
        waiting to retry at a time; already-released batches do not count.
        The whole round must fit into the regular diagnostic budget at once:
        every started and unreaped diagnostic process (retained members and
        ordinary borrowers included) plus the members still missing.  It is
        never allowed to hold half a round now and wait for an ordinary job
        to free a slot.
        """
        if batch.phase not in ("queued", "retry_wait"):
            return False
        if batch.phase == "retry_wait" and now < batch.retry_at:
            return False
        if (
            self._active_batch is not None
            and self._active_batch is not batch
            and self._active_batch.phase in ("preparing", "retry_wait")
        ):
            return False
        retained = self._batch_process_slots(batch)
        missing = batch.total_slots - retained
        # Retained members keep holding their real slots, so the whole round
        # after this launch is what must fit: every diagnostic process
        # already started (retained members included) plus the missing ones.
        return self._diagnostic_slots() + missing <= self._regular_slots

    def _make_control_paths(self, batch):
        """Create this batch's private control directory and paths.

        The directory is created once per batch, so ``SUPERVISOR_BATCH_GO``
        is a single never-before-used path shared by every member and every
        preparation round of this batch and never by another batch.  Each
        member launch gets a fresh readiness path that must not already
        exist, so an old process's readiness signal can never be mistaken
        for its replacement's.
        """
        if batch.control_dir is None:
            batch.control_dir = tempfile.mkdtemp(
                prefix="host-supervisor-batch-%d-" % batch.batch_id
            )
            batch.go_path = os.path.join(batch.control_dir, "go")
        return batch.control_dir

    def _fresh_ready_path(self, batch, index):
        path = os.path.join(
            batch.control_dir, "ready-%d-%d" % (batch.round, index)
        )
        if os.path.lexists(path):
            raise OSError("batch readiness path already exists")
        return path

    def _start_batch_round(self, batch, now):
        """Spawn every member that is not already prepared for one round."""
        self._active_batch = batch
        batch.round += 1
        batch.phase = "preparing"
        batch.retry_at = None
        batch.round_deadline = now + batch.prepare_timeout

        try:
            self._make_control_paths(batch)
        except OSError:
            # Fail before anything is launched: no member may be released.
            batch.failure = "prepare_io_error"
            self._fail_batch_round(batch, now, keep_ready=False)
            return True

        failure = None
        for index, member in enumerate(batch.members):
            if member.proc is not None:
                # Kept from the first round: it is alive, was confirmed
                # ready before the previous deadline and was never released.
                # It keeps its old readiness file and its rank in the batch.
                continue
            try:
                ready_path = self._fresh_ready_path(batch, index)
            except OSError:
                failure = "prepare_io_error"
                break
            env = dict(os.environ)
            env["SUPERVISOR_BATCH_READY"] = ready_path
            env["SUPERVISOR_BATCH_GO"] = batch.go_path
            try:
                proc = subprocess.Popen(
                    member.argv, stdin=subprocess.DEVNULL, env=env
                )
            except OSError:
                failure = "start_error"
                break
            member.proc = proc
            member.start_tick = now
            member.deadline = None
            member.ready_path = ready_path
            member.ready_tick = None
            member.result = None

        if failure is not None:
            # The failure is observed now, so the retry clock and the reap
            # both belong to this reconciliation.  At this tick no member
            # has been confirmed ready yet, so nothing can be retained.
            batch.failure = failure
            self._fail_batch_round(batch, now, keep_ready=True)
        return True

    def _settle_batch_members(self, now):
        """Advance every non-terminal batch by one reconciliation."""
        for batch in list(self._batches.values()):
            if batch.phase == "preparing":
                self._reconcile_preparing(batch, now)
            elif batch.phase == "retry_wait":
                self._reconcile_retrying(batch)
            elif batch.phase == "running":
                self._reconcile_released(batch, now)

    def _reconcile_preparing(self, batch, now):
        early_exit = False
        for member in batch.members:
            if member.proc is None:
                continue
            if member.proc.poll() is not None:
                early_exit = True
            elif (
                member.ready_tick is None
                and member.ready_path is not None
                and os.path.exists(member.ready_path)
            ):
                # Record when readiness was first confirmed.  Only readiness
                # seen strictly before the round deadline may be released or
                # retained.
                member.ready_tick = now

        if early_exit:
            # An exit observed on the same tick as the deadline wins, and an
            # alive, already-confirmed member may be retained.
            batch.failure = "early_exit"
            self._fail_batch_round(batch, now, keep_ready=True)
            return
        if now >= batch.round_deadline:
            # Being first confirmed complete on the deadline tick is too
            # late: the round fails, and no member can be retained.
            batch.failure = "ready_timeout"
            self._fail_batch_round(batch, now, keep_ready=False)
            return
        if all(
            self._member_ready(member) and member.proc.poll() is None
            for member in batch.members
        ):
            self._release_batch(batch, now)

    def _reconcile_retrying(self, batch):
        # A retained member that exits during the wait stops holding a real
        # slot; the next round simply prepares it again.  This does not spend
        # the retry: the round count only advances when a round starts.
        for member in batch.members:
            if member.proc is not None and member.proc.poll() is not None:
                self._reap_member(member)

    @staticmethod
    def _member_ready(member):
        # A member is ready only while its launch is alive (exit is checked
        # by the caller) and its readiness file exists.
        return (
            member.proc is not None
            and member.proc.poll() is None
            and member.ready_path is not None
            and os.path.exists(member.ready_path)
        )

    def _fail_batch_round(self, batch, now, keep_ready):
        """Tear down a failed round and decide on retry versus settlement.

        ``keep_ready`` is honoured only for the first round: members that
        are still alive, were confirmed ready before this round's deadline
        and were never released may keep holding their real slots while the
        batch waits to retry.  Every other member is reaped in this same
        reconciliation.  Retrying is never a third round.
        """
        keep = (
            keep_ready
            and batch.round == 1
            and self.KEEP_READY_ON_FAILURE
        )
        deadline = batch.round_deadline
        for member in batch.members:
            if member.proc is None:
                continue
            if (
                keep
                and member.proc.poll() is None
                and member.ready_tick is not None
                and deadline is not None
                and member.ready_tick < deadline
            ):
                # Alive and confirmed ready before the round's deadline;
                # it keeps holding its real slot and its readiness signal.
                continue
            self._reap_member(member)

        if batch.round >= 2:
            self._settle_prepare_failed(batch)
            return

        batch.phase = "retry_wait"
        batch.retry_at = now + batch.retry_delay
        batch.round_deadline = None
        # Still the one batch occupying the prepare/retry slot.
        self._active_batch = batch

    def _reap_member(self, member):
        if member.proc is None:
            return
        _reap_child(member.proc)
        self._discard_ready_path(member)
        member.proc = None
        member.start_tick = None
        member.deadline = None
        member.ready_path = None
        member.ready_tick = None
        member.result = None

    @staticmethod
    def _discard_ready_path(member):
        if member.ready_path is None:
            return
        try:
            os.unlink(member.ready_path)
        except OSError:
            pass

    def _release_batch(self, batch, now):
        """Publish the single GO signal that releases the whole batch."""
        try:
            if batch.go_path is None:
                raise OSError("no batch control directory")
            with open(batch.go_path, "wb"):
                pass
        except OSError:
            batch.failure = "prepare_io_error"
            self._fail_batch_round(batch, now, keep_ready=False)
            return

        batch.phase = "running"
        batch.round_deadline = None
        batch.retry_at = None
        self._remove_from_queues(batch)
        for member in batch.members:
            # The diagnostic run time starts for every member at the one
            # unified release, not at that member's own launch.
            member.start_tick = now
            member.deadline = now + batch.max_ticks
            member.result = None
        self._active_batch = None

    def _reconcile_released(self, batch, now):
        for member in batch.members:
            if member.proc is None or member.result is not None:
                continue
            code = member.proc.poll()
            if code is not None:
                # Natural exit wins over the member's own deadline.
                member.result = JobResult("exited", code)
                self._discard_ready_path(member)
                member.proc = None
            elif now >= member.deadline:
                code = _reap_child(member.proc)
                member.result = JobResult("timeout", code)
                self._discard_ready_path(member)
                member.proc = None
        if all(member.result is not None for member in batch.members):
            self._settle_finished(batch)

    def _settle_finished(self, batch):
        batch.phase = "done"
        self._remove_from_queues(batch)
        if self._active_batch is batch:
            self._active_batch = None
        batch.result = BatchResult(
            "finished",
            tuple(member.result for member in batch.members),
        )
        self._cleanup_control_files(batch)

    def _settle_prepare_failed(self, batch):
        batch.phase = "done"
        self._remove_from_queues(batch)
        if self._active_batch is batch:
            self._active_batch = None
        batch.result = BatchResult("prepare_failed", None)
        self._cleanup_control_files(batch)

    def _cleanup_control_files(self, batch):
        if batch.control_dir is None:
            return
        for member in batch.members:
            self._discard_ready_path(member)
        try:
            if batch.go_path is not None:
                os.unlink(batch.go_path)
        except OSError:
            pass
        shutil.rmtree(batch.control_dir, ignore_errors=True)
        batch.control_dir = None
        batch.go_path = None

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

    def batch_status(self, batch_id):
        """Return a read-only view of a live batch, or ``None``.

        Unknown batches, batches whose result has already been taken and
        ordinary job IDs all read as ``None``.  A ``done`` batch remains
        visible until its result is taken.
        """
        if type(batch_id) is not int or batch_id <= 0:
            return None
        batch = self._batches.get(batch_id)
        if batch is None:
            return None
        return BatchStatus(
            phase=batch.phase,
            pids=tuple(
                member.proc.pid if member.proc is not None else None
                for member in batch.members
            ),
            retry_at=batch.retry_at if batch.phase == "retry_wait" else None,
            failure=batch.failure,
        )

    def take_batch_result(self, batch_id):
        """Take a batch's terminal result exactly once.

        Non-terminal, unknown and already-taken batches return ``None``.
        Taking the result removes the batch record and releases its
        per-member record budget; it never starts new work.
        """
        if type(batch_id) is not int or batch_id <= 0:
            return None
        batch = self._batches.get(batch_id)
        if batch is None or batch.result is None:
            return None
        result = batch.result
        del self._batches[batch_id]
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
            queued=tuple(
                record.job_id
                for record in self._queue
                if isinstance(record, _HostJob)
            ),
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
        for batch in self._batches.values():
            for member in batch.members:
                if member.proc is not None:
                    _reap_child(member.proc)
                    member.proc = None
                self._discard_ready_path(member)
            self._cleanup_control_files(batch)
        self._queued.clear()
        self._queue.clear()
        self._running.clear()
        self._jobs.clear()
        self._batches.clear()
        self._active_batch = None
        self._next_start = None
        self._last_failure = None

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()
