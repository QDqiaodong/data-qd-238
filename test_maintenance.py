"""End-to-end tests for offline-maintenance coordination.

Every scenario uses real processes and the payload's own file writes as the
observable handshake.  Waiting is bounded and driven by explicit ticks, a
marker the payload writes, or the payload's real exit -- never a fixed sleep
that guesses process state.
"""

import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

from supervisor import (
    Supervisor,
    maintenance_window,
    request_maintenance,
)

# A long-running payload that really reads and writes its data directory.
#
#   argv[1]  the data directory it owns
#   argv[2]  a stop signal path; the payload exits when it appears
#
# Each start appends one "run <pid>" line to data/runs.txt.  While running it
# watches for data/poke; when that file appears it appends "poke <pid>" to
# data/pokes.txt and removes the trigger, proving the *same* process is still
# doing real writes after its controller is gone.
_PAYLOAD = r"""
import os
import sys
import time

data, stop = sys.argv[1], sys.argv[2]
os.makedirs(data, exist_ok=True)
with open(os.path.join(data, "runs.txt"), "a") as handle:
    handle.write("run %d\n" % os.getpid())
poke = os.path.join(data, "poke")
while not os.path.exists(stop):
    if os.path.exists(poke):
        try:
            os.unlink(poke)
        except FileNotFoundError:
            pass
        with open(os.path.join(data, "pokes.txt"), "a") as handle:
            handle.write("poke %d\n" % os.getpid())
    time.sleep(0.01)
"""

_HELPER_CHILD = r"""
import sys
import time

sys.path.insert(0, sys.argv[1])
from supervisor import Supervisor

root, data, stop, payload = sys.argv[2:6]
sup = Supervisor(maintenance_root=root)
sup.target((sys.executable, "-c", payload, data, stop))
print("started %r" % (sup.reconcile(0).pid,), flush=True)
time.sleep(600)
"""


class MaintenanceTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.root = str(self.tmp / "root")
        os.mkdir(self.root)
        self.data = self.tmp / "data"
        self.stop = self.tmp / "stop"
        self.argv = (
            sys.executable,
            "-c",
            _PAYLOAD,
            str(self.data),
            str(self.stop),
        )

    def tearDown(self):
        self.stop.touch()
        self._tmp.cleanup()

    # -- bounded, observable synchronization -----------------------------

    def _wait(self, predicate, timeout=15.0, message="condition"):
        deadline = time.monotonic() + timeout
        while not predicate():
            if time.monotonic() > deadline:
                self.fail("timed out waiting for %s" % message)
            time.sleep(0.005)

    def _wait_pid_gone(self, pid, timeout=15.0):
        if os.path.isdir("/proc"):
            self._wait(
                lambda: not os.path.exists("/proc/%d" % pid),
                timeout,
                "pid %d to exit" % pid,
            )
        else:  # pragma: no cover - Linux is the test host
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                try:
                    os.kill(pid, 0)
                except ProcessLookupError:
                    return
                time.sleep(0.005)
            self.fail("pid %d never exited" % pid)

    def _wait_runs(self, count, timeout=15.0):
        path = self.data / "runs.txt"
        self._wait(
            lambda: path.exists()
            and len(path.read_text().splitlines()) >= count,
            timeout,
            "%d payload writes" % count,
        )

    def _payload_pid(self):
        lines = (self.data / "runs.txt").read_text().splitlines()
        return int(lines[-1].split()[1])

    def _prove_payload_writes(self, pid):
        """Ask the real payload for a fresh write and verify its pid."""
        (self.data / "poke").touch()
        pokes = self.data / "pokes.txt"

        def wrote():
            return pokes.exists() and pokes.read_text().splitlines()

        self._wait(wrote, 10.0, "payload to record a fresh write")
        self.assertEqual(
            pokes.read_text().splitlines()[-1], "poke %d" % pid
        )

    # -- required scenario 1: live service, offline window ----------------

    def test_live_service_then_replace_data_then_restart(self):
        with Supervisor(maintenance_root=self.root) as sup:
            sup.target(self.argv)
            running = sup.reconcile(0)
            self.assertEqual(running.phase, "running")
            pid = running.pid
            self._wait_runs(1)
            # The reported pid is the real payload, not an auxiliary.
            self.assertEqual(self._payload_pid(), pid)
            (self.data / "marker.txt").write_text("original")

            # Same tick: an unregistered reconcile keeps the same process.
            again = sup.reconcile(0)
            self.assertEqual((again.phase, again.pid), ("running", pid))
            self.assertEqual(self._payload_pid(), pid)

            ticket = request_maintenance(self.root)
            self.assertIsInstance(ticket, str)
            self.assertTrue(ticket)
            # Re-registering before completion returns the same ticket.
            self.assertEqual(request_maintenance(self.root), ticket)
            # Registration alone does not start killing: the payload still
            # runs until the controller reconciles.
            os.kill(pid, 0)

            # An independent window cannot enter while the payload runs.
            with self.assertRaises(BlockingIOError):
                maintenance_window(self.root, ticket)

            # The controller really stops and reaps its own payload.
            view = sup.reconcile(0)
            self.assertEqual((view.phase, view.pid, view.next_start),
                             ("maintenance", None, None))
            self._wait_pid_gone(pid)
            self.assertEqual(self._payload_pid(), pid)  # last real writer

            # Only a real exit boundary opens the window.
            window = self._open_window(ticket)
            with window:
                # A second window cannot enter.
                with self.assertRaises(BlockingIOError):
                    maintenance_window(self.root, ticket)
                # Whole data replacement.
                import shutil

                shutil.rmtree(self.data)
                os.mkdir(self.data)
                (self.data / "current.txt").write_text("replacement")
                window.complete()
                # Completing but not exiting still blocks any service.
                with self.assertRaises(BlockingIOError):
                    maintenance_window(self.root, ticket)
                view = sup.reconcile(0)
                self.assertEqual((view.phase, view.pid), ("maintenance", None))

            # After normal exit the same-tick reconcile starts from the
            # replaced directory and the payload reads the new content.
            view = sup.reconcile(0)
            self.assertEqual(view.phase, "running")
            self.assertNotEqual(view.pid, pid)
            self._wait(lambda: (self.data / "runs.txt").exists(), 5.0,
                       "new payload to write")
            self.assertEqual(self._payload_pid(), view.pid)
            self.assertEqual(
                (self.data / "current.txt").read_text(), "replacement"
            )

            # A new round requires a fresh ticket; the old one is dead.
            with self.assertRaises(ValueError):
                maintenance_window(self.root, ticket)
            new_ticket = request_maintenance(self.root)
            self.assertNotEqual(new_ticket, ticket)

    def _open_window(self, ticket):
        """Wait (bounded) for the real exit boundary, then enter once."""
        deadline = time.monotonic() + 10.0
        while True:
            try:
                return maintenance_window(self.root, ticket)
            except BlockingIOError:
                if time.monotonic() > deadline:
                    self.fail("window never became available")
                time.sleep(0.005)

    # -- required scenario 2: controller killed, payload survives ---------

    def _spawn_controller(self):
        code = _HELPER_CHILD.replace("PAYLOAD", repr(_PAYLOAD))
        proc = subprocess.Popen(
            (sys.executable, "-c", code,
             os.path.dirname(os.path.abspath(__file__)),
             self.root, str(self.data), str(self.stop), _PAYLOAD),
            stdout=subprocess.PIPE,
            text=True,
        )
        self.addCleanup(proc.stdout.close)
        line = proc.stdout.readline().strip()
        self.assertTrue(line.startswith("started"), line)
        return proc

    def test_controller_killed_payload_keeps_working_and_window_waits(self):
        controller = self._spawn_controller()
        self._wait_runs(1)
        pid = self._payload_pid()
        os.kill(controller.pid, signal.SIGKILL)
        controller.wait()

        # The payload keeps doing real work: ask it for a new write.
        self._prove_payload_writes(pid)

        # Without any registration a fresh supervisor must not derive a
        # second payload: the old one still holds run eligibility.
        pre = Supervisor(maintenance_root=self.root)
        pre.target(self.argv)
        try:
            view = pre.reconcile(0)
            self.assertEqual((view.phase, view.pid, view.next_start),
                             ("occupied", None, None))
            self.assertEqual(
                len((self.data / "runs.txt").read_text().splitlines()), 1
            )
        finally:
            pre.close()
        # Closing the unrelated supervisor must not have touched the old
        # payload or its coordination file.
        os.kill(pid, 0)

        ticket = request_maintenance(self.root)

        # A fresh supervisor must not start a second payload...
        other = Supervisor(maintenance_root=self.root)
        other.target(self.argv)
        self.assertEqual(other.reconcile(0).phase, "maintenance")
        self.assertEqual(
            len((self.data / "runs.txt").read_text().splitlines()), 1
        )
        self.assertEqual(other.reconcile(0).pid, None)
        # ...and the old payload still blocks the window.
        with self.assertRaises(BlockingIOError):
            maintenance_window(self.root, ticket)

        # Let the old payload exit by its own test signal; no coordination
        # files are cleaned by hand.
        self.stop.touch()
        self._wait_pid_gone(pid)
        with maintenance_window(self.root, ticket) as window:
            # Half-finished repair: write then disappear without completing.
            (self.data / "current.txt").write_text("half")
        # An abnormal exit leaves the request outstanding: a successor may
        # take the same ticket over (no lingering window lock).
        with maintenance_window(self.root, ticket) as window:
            (self.data / "current.txt").write_text("final")
            window.complete()
        # Only now may the service start on the repaired data.
        self.assertEqual(other.reconcile(0).phase, "running")
        self._wait_runs(2)
        self.assertEqual(
            (self.data / "current.txt").read_text(), "final"
        )
        other.close()

    def test_hijacked_half_repair_survives_kill_and_is_completed(self):
        controller = self._spawn_controller()
        self._wait_runs(1)
        pid = self._payload_pid()
        os.kill(controller.pid, signal.SIGKILL)
        controller.wait()
        ticket = request_maintenance(self.root)
        self.stop.touch()
        self._wait_pid_gone(pid)

        # A repair process takes the window, gets killed mid-edit.
        code = r"""
import os
import sys
import time
sys.path.insert(0, sys.argv[1])
from supervisor import maintenance_window
root, ticket, data = sys.argv[2:5]
with maintenance_window(root, ticket) as window:
    open(os.path.join(data, "current.txt"), "w").write("half")
    print("editing", flush=True)
    time.sleep(600)
"""
        repair = subprocess.Popen(
            (sys.executable, "-c", code,
             os.path.dirname(os.path.abspath(__file__)),
             self.root, ticket, str(self.data)),
            stdout=subprocess.PIPE,
            text=True,
        )
        self.addCleanup(repair.stdout.close)
        self.assertEqual(repair.stdout.readline().strip(), "editing")
        os.kill(repair.pid, signal.SIGKILL)
        repair.wait()
        self.assertEqual((self.data / "current.txt").read_text(), "half")

        # Another controller still cannot start while the request is open.
        controller2 = self._spawn_controller()
        self.assertIsNone(controller2.poll())
        # It printed "started None" and did not spawn.
        self.assertEqual(
            len((self.data / "runs.txt").read_text().splitlines()), 1
        )
        os.kill(controller2.pid, signal.SIGKILL)
        controller2.wait()

        # A successor finishes the repair with the original ticket.
        with maintenance_window(self.root, ticket) as window:
            (self.data / "current.txt").write_text("final")
            window.complete()

        sup = Supervisor(maintenance_root=self.root)
        sup.target(self.argv)
        try:
            view = sup.reconcile(0)
            self.assertEqual(view.phase, "running")
            self._wait_runs(2)
            self.assertEqual(self._payload_pid(), view.pid)
            self.assertEqual(
                (self.data / "current.txt").read_text(), "final"
            )
        finally:
            sup.close()

    # -- required scenario 3: failure handling ---------------------------

    def test_window_exception_leaves_request_and_service_blocked(self):
        with Supervisor(maintenance_root=self.root) as sup:
            sup.target(self.argv)
            pid = sup.reconcile(0).pid
            self._wait_runs(1)
            ticket = request_maintenance(self.root)
            self.assertEqual(sup.reconcile(0).phase, "maintenance")
            self._wait_pid_gone(pid)

            # An exception inside the window discards only that holding and
            # must not resume the service.
            with self.assertRaises(RuntimeError):
                with maintenance_window(self.root, ticket) as window:
                    raise RuntimeError("repair blew up")
            self.assertEqual(sup.reconcile(0).phase, "maintenance")
            self.assertIsNone(sup.reconcile(0).pid)

            # The same ticket is deliberately reusable by a successor.
            with maintenance_window(self.root, ticket) as window:
                window.complete()
            self.assertEqual(sup.reconcile(0).phase, "running")
            self._wait_runs(2)

    def test_invalid_argv_start_failure_does_not_hold_eligibility(self):
        with Supervisor(maintenance_root=self.root) as sup:
            sup.target(("/nonexistent/payload-for-maintenance-test",))
            with self.assertRaises(OSError):
                sup.reconcile(0)
            # The failed start left no run eligibility: a maintenance round
            # can be registered and a window opened without delay.
            ticket = request_maintenance(self.root)
            with maintenance_window(self.root, ticket) as window:
                window.complete()

    def test_unregistered_exit_keeps_original_backoff(self):
        with Supervisor(
            maintenance_root=self.root, delay=4, max_delay=8
        ) as sup:
            sup.target(self.argv)
            pid = sup.reconcile(0).pid
            self._wait_runs(1)
            # Let the payload exit by itself, with no request outstanding.
            self.stop.touch()
            # wait_child observes the real payload exit through the helper.
            self.assertEqual(sup.wait_child(10), 0)
            self._wait_pid_gone(pid)
            backoff = sup.reconcile(10)
            self.assertEqual(backoff.phase, "backoff")
            self.assertEqual(backoff.next_start, 14)
            self.assertEqual(backoff.last_exit, 0)
            self.assertEqual(sup.reconcile(13).phase, "backoff")
            restarted = sup.reconcile(14)
            self.assertEqual(restarted.phase, "running")
            self.assertNotEqual(restarted.pid, pid)

    def test_unregistered_second_instance_reports_occupied(self):
        with Supervisor(maintenance_root=self.root) as first:
            first.target(self.argv)
            pid = first.reconcile(0).pid
            self._wait_runs(1)
            second = Supervisor(maintenance_root=self.root)
            second.target(self.argv)
            try:
                view = second.reconcile(0)
                self.assertEqual((view.phase, view.pid, view.next_start),
                                 ("occupied", None, None))
                self.assertEqual(
                    len((self.data / "runs.txt").read_text().splitlines()), 1
                )
            finally:
                second.close()
            # The first instance is unaffected and still owns the payload.
            self.assertEqual(first.reconcile(0).pid, pid)

    def test_controller_close_does_not_close_a_foreign_window(self):
        with Supervisor(maintenance_root=self.root) as sup:
            sup.target(self.argv)
            pid = sup.reconcile(0).pid
            self._wait_runs(1)
            ticket = request_maintenance(self.root)
            self.assertEqual(sup.reconcile(0).phase, "maintenance")
            self._wait_pid_gone(pid)

            # Another process holds the window while this controller closes.
            holder = subprocess.Popen(
                (
                    sys.executable,
                    "-c",
                    r"""
import sys
sys.path.insert(0, sys.argv[1])
from supervisor import maintenance_window
window = maintenance_window(sys.argv[2], sys.argv[3])
print("holding", flush=True)
input()
window.complete()
window.__exit__(None, None, None)
""",
                    os.path.dirname(os.path.abspath(__file__)),
                    self.root,
                    ticket,
                ),
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                text=True,
            )
            self.addCleanup(holder.stdin.close)
            self.addCleanup(holder.stdout.close)
            self.assertEqual(holder.stdout.readline().strip(), "holding")
            sup.close()
            # The request survives and the foreign window is still valid:
            # no other window can enter, and the service still cannot start.
            with self.assertRaises(BlockingIOError):
                maintenance_window(self.root, ticket)
            successor = Supervisor(maintenance_root=self.root)
            successor.target(self.argv)
            try:
                self.assertEqual(
                    successor.reconcile(0).phase, "maintenance"
                )
            finally:
                successor.close()
            holder.stdin.write("\n")
            holder.stdin.flush()
            holder.wait(timeout=10)
            self.assertEqual(holder.returncode, 0)
            # Only after the holder really exits does the round end.
            final = Supervisor(maintenance_root=self.root)
            final.target(self.argv)
            try:
                self.assertEqual(final.reconcile(0).phase, "running")
            finally:
                final.close()


if __name__ == "__main__":
    unittest.main()
