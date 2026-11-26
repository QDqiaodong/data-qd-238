"""End-to-end tests for DependencySupervisor.

Real source and worker processes talk over real Unix sockets.  Process
state is inspected through the supervisor and explicit ticks; the only
polling is waiting for a socket the trusted adapter is about to use.
"""

import os
import socket
import sys
import tempfile
import time
from unittest import TestCase

from supervisor import DependencySupervisor

# Upstream query service.  It answers each request over an AF_UNIX stream
# socket at $SUPERVISOR_ENDPOINT and echoes that endpoint, so the caller can
# always tell which upstream instance served the request.
_SOURCE = r"""
import os
import socket

path = os.environ["SUPERVISOR_ENDPOINT"]
server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
server.bind(path)
server.listen(16)
while True:
    conn, _ = server.accept()
    with conn:
        data = conn.recv(4096)
        if data:
            conn.sendall(("source|%s|%s" % (path, data.decode())).encode())
"""

# Downstream read-only service.  Every request re-reads the upstream address
# from the config file the trusted adapter rewrites, forwards the request,
# and keeps an in-process request counter mirrored to a file.  A fresh
# process therefore restarts that counter at 1.
_WORKER = r"""
import os
import socket
import sys

path = os.environ["SUPERVISOR_ENDPOINT"]
binding_file = sys.argv[1]
count_file = sys.argv[2]
server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
server.bind(path)
server.listen(16)
counter = 0
while True:
    conn, _ = server.accept()
    with conn:
        data = conn.recv(4096)
        if not data:
            continue
        try:
            with open(binding_file) as f:
                address = f.read().strip()
        except OSError:
            address = ""
        if not address:
            conn.sendall(b"unbound")
            continue
        upstream = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            upstream.connect(address)
            upstream.sendall(data)
            reply = upstream.recv(4096)
        except OSError:
            reply = b"upstream-down"
        finally:
            upstream.close()
        counter += 1
        with open(count_file, "w") as f:
            f.write(str(counter))
        conn.sendall(reply)
"""


class DependencySupervisorTest(TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = self._tmp.name
        self.binding_file = os.path.join(self.tmp, "binding")
        self.count_file = os.path.join(self.tmp, "counts")
        with open(self.count_file, "w") as f:
            f.write("0")
        self.source_argv = (sys.executable, "-c", _SOURCE)
        self.worker_argv = (
            sys.executable,
            "-c",
            _WORKER,
            self.binding_file,
            self.count_file,
        )

    def tearDown(self):
        self._tmp.cleanup()

    # - helpers ---------------------------------------------------------

    def _make(self, **kw):
        return DependencySupervisor(self.source_argv, self.worker_argv, **kw)

    def _wait_endpoint(self, endpoint, timeout=5.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if os.path.exists(endpoint):
                try:
                    probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                    probe.connect(endpoint)
                    probe.close()
                    return
                except OSError:
                    pass
            time.sleep(0.01)
        self.fail("endpoint never became usable: %s" % endpoint)

    def _start_source(self, sup, tick):
        view = sup.reconcile(tick)
        self.assertEqual(view.source.phase, "warming")
        candidate = view.source.warming
        self.assertIsNotNone(candidate)
        self._wait_endpoint(candidate.endpoint)
        self.assertTrue(sup.mark_source_ready(candidate.generation))
        view = sup.reconcile(tick)
        self.assertEqual(view.source.phase, "running")
        self.assertEqual(view.source.active.endpoint, candidate.endpoint)
        return view

    def _configure_and_confirm(self, sup, view):
        binding = view.pending_binding
        self.assertIsNotNone(binding)
        # The trusted adapter writes the upstream address into the worker's
        # config, checks the upstream is reachable, then confirms.
        with open(self.binding_file, "w") as f:
            f.write(binding.source.endpoint)
        self._wait_endpoint(binding.source.endpoint)
        self.assertTrue(sup.confirm_binding(binding))
        return binding

    def _query(self, lease, payload="query"):
        self._wait_endpoint(lease.endpoint)
        client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        client.connect(lease.endpoint)
        client.sendall(payload.encode())
        try:
            return client.recv(4096).decode()
        finally:
            client.close()

    def _count(self):
        with open(self.count_file) as f:
            return int(f.read() or "0")

    def _assert_reaped(self, proc):
        # Popen.poll()/wait() observe the real child exit; the supervisor
        # reaps synchronously on close and on the recycle branch.
        self.assertIsNotNone(proc.poll(), "direct child was not reaped")

    # - required scenarios ---------------------------------------------

    def test_binding_gates_worker_but_source_stays_dispatchable(self):
        with self._make(ready_timeout=2, delay=2) as sup:
            view = self._start_source(sup, 0)

            # The upstream serves its own callers independently.
            source_lease = sup.acquire("source")
            self.assertIsNotNone(source_lease)
            endpoint = view.source.active.endpoint
            self.assertEqual(
                self._query(source_lease),
                "source|%s|query" % endpoint,
            )
            self.assertTrue(sup.release(source_lease))

            # A worker is started under the live upstream, but no lease is
            # available before a binding is confirmed and reconciled.
            view = sup.reconcile(0)
            self.assertIsNotNone(view.worker)
            self.assertFalse(view.worker_serving)
            self.assertIsNotNone(view.pending_binding)
            self.assertEqual(view.pending_binding.source.generation,
                             view.source.active.generation)
            self.assertIsNone(sup.acquire("worker"))

            # Same tick, same processes: the pending binding is retained.
            again = sup.reconcile(0)
            self.assertIs(again.pending_binding, view.pending_binding)

            binding = self._configure_and_confirm(sup, view)
            # Confirmed, but not yet reconciled: still no dispatch.
            self.assertIsNone(sup.acquire("worker"))
            # Re-confirming the same still-pending binding is idempotent.
            self.assertTrue(sup.confirm_binding(binding))

            view = sup.reconcile(0)
            self.assertTrue(view.worker_serving)
            self.assertIsNone(view.pending_binding)
            worker_lease = sup.acquire("worker")
            self.assertIsNotNone(worker_lease)
            self.assertEqual(
                self._query(worker_lease),
                "source|%s|query" % endpoint,
            )
            self.assertEqual(self._count(), 1)

            # Exhausting the upstream quota must not gate the downstream.
            source_leases = []
            while len(source_leases) < sup.MAX_LEASES:
                lease = sup.acquire("source")
                self.assertIsNotNone(lease)
                source_leases.append(lease)
            with self.assertRaises(OverflowError):
                sup.acquire("source")
            worker_lease2 = sup.acquire("worker")
            self.assertIsNotNone(worker_lease2)
            self.assertEqual(
                self._query(worker_lease2),
                "source|%s|query" % endpoint,
            )
            self.assertEqual(self._count(), 2)
            for lease in source_leases:
                self.assertTrue(sup.release(lease))
            self.assertTrue(sup.release(worker_lease2))

    def test_retained_worker_rebinds_to_third_upstream(self):
        with self._make(ready_timeout=2, delay=2, max_delay=4) as sup:
            view = self._start_source(sup, 0)
            view = sup.reconcile(0)
            first_binding = self._configure_and_confirm(sup, view)
            view = sup.reconcile(0)
            self.assertTrue(view.worker_serving)
            first_endpoint = view.source.active.endpoint
            first_lease = sup.acquire("worker")
            self.assertEqual(
                self._query(first_lease),
                "source|%s|query" % first_endpoint,
            )
            self.assertEqual(self._count(), 1)
            worker_pid = view.worker.pid
            first_source = sup._source_active

            # The upstream dies; the worker is still alive.  Before the next
            # reconcile, the stale upstream config cannot dispatch.
            first_source.proc.kill()
            first_source.proc.wait()
            self.assertIsNone(sup.acquire("worker"))

            view = sup.reconcile(1)
            self.assertIsNone(view.source.active)
            self.assertEqual(view.source.next_start, 3)
            self.assertEqual(view.source.last_failure, "exit")
            self.assertFalse(view.worker_serving)
            self.assertIsNone(view.pending_binding)
            self.assertIsNone(sup.acquire("worker"))
            # Retained route: the same downstream process is still alive and
            # no replacement was started during the upstream backoff.
            self.assertEqual(view.worker.pid, worker_pid)
            self.assertIsNone(sup._worker.proc.poll())

            backoff = sup.reconcile(2)
            self.assertIsNone(backoff.source.warming)
            self.assertEqual(backoff.source.phase, "backoff")
            self.assertEqual(backoff.worker.pid, worker_pid)

            # A second upstream becomes ready and yields a fresh binding.
            view = self._start_source(sup, 3)
            self.assertNotEqual(
                view.source.active.endpoint, first_endpoint
            )
            self.assertIsNotNone(view.pending_binding)
            self.assertEqual(view.pending_binding.worker.pid, worker_pid)
            self.assertIsNone(sup.acquire("worker"))
            second_binding = view.pending_binding
            first_binding_still_stale = first_binding
            self.assertFalse(sup.confirm_binding(first_binding_still_stale))

            # It exits before confirmation; nothing may stay confirmed.
            second_source = sup._source_active
            second_source.proc.kill()
            second_source.proc.wait()
            self.assertFalse(sup.confirm_binding(second_binding))
            view = sup.reconcile(4)
            self.assertIsNone(view.source.active)
            self.assertEqual(view.source.next_start, 8)
            self.assertIsNone(view.pending_binding)
            self.assertFalse(view.worker_serving)
            self.assertEqual(view.worker.pid, worker_pid)
            self.assertIsNone(sup.acquire("worker"))

            # A third upstream is the one that finally serves.
            view = self._start_source(sup, 8)
            self.assertEqual(view.worker.pid, worker_pid)
            self.assertIsNotNone(view.pending_binding)
            self.assertFalse(sup.confirm_binding(first_binding))
            self.assertFalse(sup.confirm_binding(second_binding))
            self.assertIsNone(sup.acquire("worker"))

            third_binding = self._configure_and_confirm(sup, view)
            self.assertIsNone(sup.acquire("worker"))
            view = sup.reconcile(8)
            self.assertTrue(view.worker_serving)
            lease = sup.acquire("worker")
            self.assertIsNotNone(lease)
            endpoint = view.source.active.endpoint
            self.assertEqual(
                self._query(lease),
                "source|%s|query" % endpoint,
            )
            # Same downstream process: its in-process counter continued.
            self.assertEqual(self._count(), 2)
            self.assertEqual(third_binding.worker.pid, worker_pid)

    def test_worker_exit_keeps_source_and_needs_a_fresh_binding(self):
        with self._make(ready_timeout=2, delay=2, max_delay=4) as sup:
            view = self._start_source(sup, 0)
            view = sup.reconcile(0)
            first_binding = self._configure_and_confirm(sup, view)
            view = sup.reconcile(0)
            self.assertTrue(view.worker_serving)
            endpoint = view.source.active.endpoint
            first_lease = sup.acquire("worker")
            self.assertEqual(
                self._query(first_lease),
                "source|%s|query" % endpoint,
            )
            self.assertEqual(self._count(), 1)
            first_worker_pid = view.worker.pid
            worker_proc = sup._worker.proc
            source_proc = sup._source_active.proc

            # Only the downstream dies.  The upstream keeps serving.
            worker_proc.kill()
            worker_proc.wait()
            self.assertIsNone(sup.acquire("worker"))
            source_lease = sup.acquire("source")
            self.assertIsNotNone(source_lease)
            self.assertEqual(
                self._query(source_lease),
                "source|%s|query" % endpoint,
            )
            self.assertTrue(sup.release(source_lease))

            view = sup.reconcile(1)
            self.assertEqual(view.source.phase, "running")
            self.assertEqual(view.source.active.endpoint, endpoint)
            self.assertIsNone(view.worker)
            self.assertFalse(view.worker_serving)
            self.assertIsNone(view.pending_binding)
            self.assertFalse(sup.confirm_binding(first_binding))

            # The source is entirely unaffected by the downstream retry.
            source_lease = sup.acquire("source")
            self.assertIsNotNone(source_lease)
            self.assertEqual(
                self._query(source_lease),
                "source|%s|query" % endpoint,
            )
            self.assertTrue(sup.release(source_lease))

            # The replacement worker earns a brand-new binding; the old
            # confirmation cannot carry over to it.
            view = sup.reconcile(3)
            self.assertIsNotNone(view.worker)
            self.assertNotEqual(view.worker.pid, first_worker_pid)
            self.assertIsNotNone(view.pending_binding)
            self.assertFalse(view.worker_serving)
            self.assertFalse(sup.confirm_binding(first_binding))
            self.assertIsNone(sup.acquire("worker"))
            self._configure_and_confirm(sup, view)
            view = sup.reconcile(3)
            self.assertTrue(view.worker_serving)
            lease = sup.acquire("worker")
            self.assertIsNotNone(lease)
            self.assertEqual(
                self._query(lease),
                "source|%s|query" % endpoint,
            )
            # A fresh downstream process restarted its request counter.
            self.assertEqual(self._count(), 1)

            # Closing reaps both roles and invalidates old confirmation.
            replacement_proc = sup._worker.proc
            sup.close()
            self._assert_reaped(worker_proc)
            self._assert_reaped(source_proc)
            self._assert_reaped(replacement_proc)
            self.assertIsNone(sup._worker)
            self.assertIsNone(sup._source_active)
            self.assertIsNone(sup._source_warming)
            self.assertFalse(sup.confirm_binding(first_binding))
            self.assertIsNone(sup.acquire("worker"))
            self.assertIsNone(sup.acquire("source"))
            with self.assertRaises(RuntimeError):
                sup.reconcile(4)
            sup.close()  # idempotent

    def test_unserved_worker_ready_timeout_recycles_and_backs_off(self):
        with self._make(ready_timeout=2, delay=2, max_delay=4) as sup:
            self._start_source(sup, 0)
            view = sup.reconcile(0)
            self.assertIsNotNone(view.worker)
            worker_pid = view.worker.pid
            worker_proc = sup._worker.proc
            binding = view.pending_binding
            self.assertIsNotNone(binding)
            self.assertIsNone(sup.acquire("worker"))

            # Still unconfirmed at the ready deadline: recycled.
            view = sup.reconcile(2)
            self.assertIsNone(view.worker)
            self.assertIsNone(view.pending_binding)
            self.assertFalse(view.worker_serving)
            self.assertFalse(sup.confirm_binding(binding))
            self._assert_reaped(worker_proc)

            # Downstream backoff; the upstream is untouched.
            view = sup.reconcile(3)
            self.assertIsNone(view.worker)
            self.assertEqual(view.source.phase, "running")
            view = sup.reconcile(4)
            self.assertIsNotNone(view.worker)
            self.assertNotEqual(view.worker.pid, worker_pid)
            self.assertIsNotNone(view.pending_binding)

    def test_worker_never_starts_without_a_live_active_source(self):
        # The source exits at once, so the worker retry becomes due while
        # there is no active upstream; it still must not start.
        dead_source = (sys.executable, "-c", "raise SystemExit(9)")
        sup = DependencySupervisor(
            dead_source, self.worker_argv, ready_timeout=1,
            delay=2, max_delay=4,
        )
        try:
            first = sup.reconcile(0)
            self.assertEqual(first.source.phase, "warming")
            self.assertIsNone(first.worker)
            gone = sup.reconcile(1)
            self.assertEqual(gone.source.next_start, 3)
            self.assertIsNone(gone.worker)
            # Beyond the worker's would-be retry horizon and past the
            # source's own backoff: a candidate exists but is still only
            # warming, so the worker may not launch yet.
            view = sup.reconcile(4)
            self.assertEqual(view.source.phase, "warming")
            self.assertIsNone(view.worker)
            self.assertIsNone(sup.acquire("worker"))
            self.assertIsNone(sup.acquire("source"))
        finally:
            sup.close()

    def test_confirmation_rejected_after_close_and_after_consumption(self):
        with self._make(ready_timeout=2, delay=2) as sup:
            self._start_source(sup, 0)
            view = sup.reconcile(0)
            binding = self._configure_and_confirm(sup, view)
            view = sup.reconcile(0)
            self.assertTrue(view.worker_serving)
            # The binding was consumed by the successful reconciliation.
            self.assertFalse(sup.confirm_binding(binding))
            sup.close()
            self.assertFalse(sup.confirm_binding(binding))

