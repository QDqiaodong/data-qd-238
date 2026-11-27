"""Tests for HostSupervisor's bounded diagnostic report capture.

Real child processes write to their standard streams; every process-state
synchronization uses either a marker the child itself produces or repeated
same-tick reconciliations -- never a fixed sleep that guesses state.
"""

import os
import sys
import tempfile
import time
import unittest
from pathlib import Path

from supervisor import HostSupervisor, JobResult, _ReportCapture

# A service that runs until a trigger file appears, then exits 0.
_SERVICE_WAIT = r"""
import os
import sys
import time

marker = sys.argv[1]
while not os.path.exists(marker):
    time.sleep(0.02)
"""

_LONG_JOB = "import time; time.sleep(300)"

# Write far more than any pipe can hold to BOTH streams, then signal real
# completion through a marker file the parent watches.
_BIG_WRITER = r"""
import sys

n = int(sys.argv[2])
sys.stdout.buffer.write(b"o" * n)
sys.stdout.flush()
sys.stderr.buffer.write(b"e" * n)
sys.stderr.flush()
open(sys.argv[1], "w").write("done")
import time
time.sleep(300)
"""

# Emit known bytes on both streams and then stay alive until reaped.
_EMIT_THEN_WAIT = r"""
import sys
import time

sys.stdout.buffer.write(sys.argv[2].encode("latin1"))
sys.stdout.flush()
sys.stderr.buffer.write(sys.argv[3].encode("latin1"))
sys.stderr.flush()
time.sleep(300)
"""


def _running_ids(view):
    return {j.job_id for j in view.running}


class ReportCaptureTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.trigger = self.tmp / "trigger"
        self.service_argv = (
            sys.executable,
            "-c",
            _SERVICE_WAIT,
            str(self.trigger),
        )

    def tearDown(self):
        self._tmp.cleanup()

    def _make(self, **kwargs):
        kwargs.setdefault("total_slots", 5)
        kwargs.setdefault("service_slots", 2)
        kwargs.setdefault("delay", 4)
        kwargs.setdefault("max_delay", 8)
        return HostSupervisor(self.service_argv, **kwargs)

    def _wait_view(self, sup, tick, predicate, timeout=5.0):
        deadline = time.monotonic() + timeout
        view = sup.reconcile(tick)
        while not predicate(view):
            if time.monotonic() > deadline:
                self.fail("condition never observed; last view=%r" % (view,))
            time.sleep(0.01)
            view = sup.reconcile(tick)
        return view

    def _wait_job_done(self, sup, tick, job_id):
        return self._wait_view(
            sup, tick, lambda v: job_id not in _running_ids(v)
        )

    def _wait_marker(self, path, timeout=10.0):
        deadline = time.monotonic() + timeout
        while not path.exists():
            if time.monotonic() > deadline:
                self.fail("child marker %r never appeared" % path)
            time.sleep(0.01)

    # -- validation -----------------------------------------------------

    def test_report_arguments_are_validated_without_state_change(self):
        ok = self.service_argv
        for bad in (0, (1 << 20) + 1, -1, True, 1.5):
            with self.assertRaises(ValueError):
                HostSupervisor(
                    ok, total_slots=4, service_slots=2, report_budget=bad
                )
        # A boundary value is accepted.
        HostSupervisor(
            ok, total_slots=4, service_slots=2, report_budget=1 << 20
        ).close()

        with self._make() as sup:
            with self.assertRaises(ValueError):
                sup.submit(ok, slots=1, max_ticks=5, report_limit=1)
        with self._make(report_budget=100) as sup:
            for bad in (0, 101, True):
                with self.assertRaises(ValueError):
                    sup.submit(
                        ok, slots=1, max_ticks=5, report_limit=bad
                    )
            with self.assertRaises(ValueError):
                sup.submit(
                    ok,
                    slots=1,
                    max_ticks=5,
                    report_discardable=True,
                )
            with self.assertRaises(ValueError):
                sup.submit(
                    ok,
                    slots=1,
                    max_ticks=5,
                    report_limit=10,
                    report_discardable=1,
                )
            self.assertEqual(sup._jobs, {})
            self.assertEqual(sup._queued, [])
            # A rejected submit must not consume a job id either.
            seq_before = sup._job_seq
            with self.assertRaises(ValueError):
                sup.submit(ok, slots=1, max_ticks=5, report_limit=101)
            self.assertEqual(sup._job_seq, seq_before)

    # -- basic capture shapes ------------------------------------------

    def test_non_capturing_job_keeps_original_result_shape(self):
        with self._make(report_budget=256) as sup:
            sup.reconcile(0)
            job_id = sup.submit(
                (sys.executable, "-c", "import sys; sys.exit(3)"),
                slots=1,
                max_ticks=10,
            )
            self._wait_job_done(sup, 1, job_id)
            self.assertEqual(
                sup.take_result(job_id), JobResult("exited", 3)
            )

    def test_complete_report_returns_raw_bytes_per_stream(self):
        with self._make(report_budget=256) as sup:
            sup.reconcile(0)
            script = (
                "import sys\n"
                "sys.stdout.buffer.write(bytes(range(200)))\n"
                "sys.stdout.flush()\n"
                "sys.stderr.buffer.write(bytes(range(200, 256)))\n"
                "sys.stderr.flush()\n"
            )
            job_id = sup.submit(
                (sys.executable, "-c", script),
                slots=1,
                max_ticks=10,
                report_limit=256,
            )
            self._wait_job_done(sup, 1, job_id)
            result = sup.take_result(job_id)
            self.assertEqual(result.report_state, "complete")
            self.assertEqual(result.stdout, bytes(range(200)))
            self.assertEqual(result.stderr, bytes(range(200, 256)))
            self.assertIsInstance(result.stdout, bytes)
            self.assertIsInstance(result.stderr, bytes)
            # One-shot delivery.
            self.assertIsNone(sup.take_result(job_id))

    def test_exact_byte_limit_is_complete_but_one_over_overflows(self):
        script = (
            "import sys\n"
            "sys.stdout.buffer.write(bytes(range(200)))\n"
            "sys.stdout.flush()\n"
            "sys.stderr.buffer.write(bytes(range(200, 256)))\n"
            "sys.stderr.flush()\n"
        )
        with self._make(report_budget=512) as sup:
            sup.reconcile(0)
            exact = sup.submit(
                (sys.executable, "-c", script),
                slots=1,
                max_ticks=10,
                report_limit=256,
            )
            over = sup.submit(
                (sys.executable, "-c", script),
                slots=1,
                max_ticks=10,
                report_limit=255,
            )
            self._wait_job_done(sup, 1, exact)
            r1 = sup.take_result(exact)
            self.assertEqual(r1.report_state, "complete")
            self.assertEqual(len(r1.stdout) + len(r1.stderr), 256)
            self._wait_job_done(sup, 2, over)
            r2 = sup.take_result(over)
            self.assertEqual(r2.report_state, "overflow")
            # A truncated prefix must never masquerade as evidence.
            self.assertIsNone(r2.stdout)
            self.assertIsNone(r2.stderr)

    def test_empty_streams_are_complete_empty_bytes(self):
        with self._make(report_budget=64) as sup:
            sup.reconcile(0)
            job_id = sup.submit(
                (sys.executable, "-c", "pass"),
                slots=1,
                max_ticks=10,
                report_limit=64,
            )
            self._wait_job_done(sup, 1, job_id)
            result = sup.take_result(job_id)
            self.assertEqual(result.report_state, "complete")
            self.assertEqual(result.stdout, b"")
            self.assertEqual(result.stderr, b"")

    def test_failed_launch_is_not_started_not_capture_error(self):
        with self._make(report_budget=64) as sup:
            sup.reconcile(0)
            job_id = sup.submit(
                ("/nonexistent/host-supervisor-report-missing",),
                slots=1,
                max_ticks=10,
                report_limit=64,
            )
            sup.reconcile(1)
            result = sup.take_result(job_id)
            self.assertEqual(result.outcome, "start_error")
            self.assertEqual(result.report_state, "not_started")
            self.assertIsNone(result.stdout)
            self.assertIsNone(result.stderr)
            # The failed launch held no reservation.
            self.assertEqual(sup._report_reserved(), 0)

    # -- required scenario: overflow without deadlock ------------------

    def test_large_writes_never_block_and_report_overflow(self):
        marker = self.tmp / "big-done"
        with self._make(report_budget=1 << 20) as sup:
            sup.reconcile(0)
            job_id = sup.submit(
                (sys.executable, "-c", _BIG_WRITER, str(marker), "2000000"),
                slots=1,
                max_ticks=100,
                report_limit=4096,
            )
            view = sup.reconcile(1)
            self.assertIn(job_id, _running_ids(view))
            # Keep reconciling at the same tick so both pipes are pumped;
            # the child's own marker proves it really finished both writes
            # rather than blocking on pipe capacity.
            deadline = time.monotonic() + 10
            while not marker.exists():
                if time.monotonic() > deadline:
                    self.fail("diagnostic blocked on a full pipe")
                sup.reconcile(1)
                time.sleep(0.005)
            # Overflow must not kill or otherwise disturb the job.
            view = sup.reconcile(1)
            self.assertIn(job_id, _running_ids(view))

            # Its own deadline ends it; the real return code survives.
            view = sup.reconcile(101)
            self.assertNotIn(job_id, _running_ids(view))
            result = sup.take_result(job_id)
            self.assertEqual(result.outcome, "timeout")
            self.assertIsInstance(result.returncode, int)
            self.assertEqual(result.report_state, "overflow")
            self.assertIsNone(result.stdout)
            self.assertIsNone(result.stderr)

    # -- required scenario 1: budget gating and eviction ---------------

    def _exited_evidence(self, sup, limit, discardable, payload=192):
        job_id = sup.submit(
            (
                sys.executable,
                "-c",
                "import sys; sys.stdout.write('a' * %d)" % payload,
            ),
            slots=1,
            max_ticks=50,
            report_limit=limit,
            report_discardable=discardable,
        )
        self._wait_job_done(sup, 1, job_id)
        return job_id

    def test_discardable_evidence_routes_are_both_implemented(self):
        # The same input may legally resolve two ways; assert the route the
        # implementation actually takes is internally consistent.
        with self._make(report_budget=256) as sup:
            sup.reconcile(0)
            a_id = self._exited_evidence(
                sup, 192, True  # A: 192 bytes, unclaimed, discardable
            )
            b_id = sup.submit(
                (sys.executable, "-c", _LONG_JOB),
                slots=1,
                max_ticks=100,
                report_limit=128,
            )
            c_id = sup.submit(
                (sys.executable, "-c", _LONG_JOB),
                slots=1,
                max_ticks=100,
                report_limit=64,
            )
            view = sup.reconcile(2)
            running = _running_ids(view)
            self.assertIn(c_id, running)  # C always fits (192 + 64 = 256)
            if b_id in running:
                # Eviction route: both really dispatched this tick.
                self.assertEqual(view.queued, ())
                a_result = sup.take_result(a_id)
                self.assertEqual(a_result.report_state, "evicted")
                self.assertIsNone(a_result.stdout)
                self.assertIsNone(a_result.stderr)
                # Original process outcome is preserved.
                self.assertEqual(a_result.outcome, "exited")
                self.assertEqual(a_result.returncode, 0)
            else:
                # Retention route: B waits, A's full evidence is delivered.
                self.assertEqual(view.queued, (b_id,))
                a_result = sup.take_result(a_id)
                self.assertEqual(a_result.report_state, "complete")
                self.assertEqual(len(a_result.stdout), 192)
                # The same tick then has room and must really dispatch B.
                view = sup.reconcile(2)
                self.assertIn(b_id, _running_ids(view))
            # Evidence is never delivered twice.
            self.assertIsNone(sup.take_result(a_id))

    def test_must_keep_evidence_blocks_only_the_oversized_job(self):
        with self._make(report_budget=256) as sup:
            sup.reconcile(0)
            a_id = self._exited_evidence(
                sup, 192, False  # must be retained
            )
            b_id = sup.submit(
                (sys.executable, "-c", _LONG_JOB),
                slots=1,
                max_ticks=100,
                report_limit=128,
            )
            c_id = sup.submit(
                (sys.executable, "-c", _LONG_JOB),
                slots=1,
                max_ticks=100,
                report_limit=64,
            )
            view = sup.reconcile(2)
            self.assertEqual(view.queued, (b_id,))
            self.assertEqual(_running_ids(view), {c_id})
            # A is untouched and delivered in full exactly once.
            a_result = sup.take_result(a_id)
            self.assertEqual(a_result.report_state, "complete")
            self.assertEqual(len(a_result.stdout), 192)
            self.assertIsNone(sup.take_result(a_id))
            # Freeing A lets B start on the same tick.
            view = sup.reconcile(2)
            self.assertEqual(_running_ids(view), {b_id, c_id})

    def test_no_eviction_when_space_already_suffices(self):
        with self._make(report_budget=256) as sup:
            sup.reconcile(0)
            a_id = self._exited_evidence(sup, 64, True, payload=64)
            b_id = sup.submit(
                (sys.executable, "-c", _LONG_JOB),
                slots=1,
                max_ticks=100,
                report_limit=128,
            )
            # 64 retained + 128 reserved = 192 <= 256: no eviction needed.
            view = sup.reconcile(2)
            self.assertIn(b_id, _running_ids(view))
            a_result = sup.take_result(a_id)
            self.assertEqual(a_result.report_state, "complete")
            self.assertEqual(len(a_result.stdout), 64)

    def test_eviction_does_not_delete_the_result_record(self):
        # The job record and its process outcome survive eviction; only the
        # evidence bytes are dropped, and the result is still taken once.
        with self._make(report_budget=256) as sup:
            sup.reconcile(0)
            a_id = self._exited_evidence(sup, 192, True)
            b_id = sup.submit(
                (sys.executable, "-c", _LONG_JOB),
                slots=1,
                max_ticks=100,
                report_limit=128,
            )
            sup.reconcile(2)
            self.assertIn(a_id, sup._jobs)
            self.assertEqual(
                sup._jobs[a_id].result.report_state, "evicted"
            )
            result = sup.take_result(a_id)
            self.assertEqual(result.outcome, "exited")
            self.assertEqual(result.returncode, 0)
            self.assertIsNone(result.stdout)
            self.assertIsNone(result.stderr)
            self.assertIsNone(sup.take_result(a_id))

    def test_budget_head_of_queue_does_not_block_later_jobs(self):
        with self._make(report_budget=128) as sup:
            sup.reconcile(0)
            holder = sup.submit(
                (sys.executable, "-c", _LONG_JOB),
                slots=1,
                max_ticks=100,
                report_limit=128,
            )
            sup.reconcile(1)
            blocked = sup.submit(
                (sys.executable, "-c", _LONG_JOB),
                slots=1,
                max_ticks=100,
                report_limit=64,
            )
            eligible_capture = sup.submit(
                (sys.executable, "-c", _LONG_JOB),
                slots=1,
                max_ticks=100,
            )
            view = sup.reconcile(2)
            self.assertEqual(view.queued, (blocked,))
            self.assertEqual(
                _running_ids(view), {holder, eligible_capture}
            )

    def test_zero_byte_running_capture_still_holds_full_reservation(self):
        with self._make(report_budget=128) as sup:
            sup.reconcile(0)
            first = sup.submit(
                (sys.executable, "-c", _LONG_JOB),  # never writes
                slots=1,
                max_ticks=100,
                report_limit=128,
            )
            sup.reconcile(1)
            second = sup.submit(
                (sys.executable, "-c", _LONG_JOB),
                slots=1,
                max_ticks=100,
                report_limit=1,
            )
            view = sup.reconcile(1)
            self.assertEqual(view.queued, (second,))
            self.assertEqual(_running_ids(view), {first})
            # End the holder at its deadline (start tick 1 + 100 = 101);
            # its empty complete evidence occupies zero bytes, so the whole
            # reservation is released.
            self._wait_job_done(sup, 101, first)
            first_result = sup.take_result(first)
            self.assertEqual(first_result.report_state, "complete")
            self.assertEqual(
                len(first_result.stdout) + len(first_result.stderr), 0
            )
            self.assertEqual(sup._report_retained(), 0)
            view = sup.reconcile(101)
            self.assertIn(second, _running_ids(view))

    # -- required scenario 3: reclaimed borrower keeps evidence ---------

    def test_reclaimed_borrower_delivers_captured_bytes_same_tick(self):
        with self._make(report_budget=4096) as sup:
            view = sup.reconcile(0)
            service_pid = view.service_pid
            # Occupy the three regular slots while the service is healthy.
            normal = sup.submit(
                (sys.executable, "-c", _LONG_JOB),
                slots=3,
                max_ticks=100,
            )
            sup.reconcile(0)
            self.trigger.touch()
            self._wait_view(sup, 10, lambda v: v.service_pid is None)
            self.assertEqual(sup.reconcile(10).service_next_start, 14)

            job_id = sup.submit(
                (
                    sys.executable,
                    "-c",
                    _EMIT_THEN_WAIT,
                    "ignored",
                    "out-data",
                    "err-data",
                ),
                slots=2,
                max_ticks=100,
                interruptible=True,
                report_limit=256,
            )
            sup.reconcile(10)
            # Synchronize on the captured bytes rather than on wall time.
            self._wait_view(
                sup,
                10,
                lambda v: sup._jobs[job_id].capture is not None
                and sup._jobs[job_id].capture.total >= 16,
            )

            # The restart tick reclaims the borrower and restarts the
            # service within one reconciliation.
            view = sup.reconcile(14)
            result = sup.take_result(job_id)
            self.assertEqual(result.outcome, "reclaimed")
            self.assertIsInstance(result.returncode, int)
            self.assertEqual(result.report_state, "complete")
            self.assertEqual(result.stdout, b"out-data")
            self.assertEqual(result.stderr, b"err-data")
            self.assertIsNotNone(view.service_pid)
            self.assertNotEqual(view.service_pid, service_pid)
            # The regular job is untouched; no reservation leaks.
            self.assertEqual(_running_ids(view), {normal})
            self.assertEqual(sup._report_reserved(), 0)

    # -- eviction authorization and accounting edges -------------------

    def test_eviction_followed_by_failed_launch_keeps_bytes_discarded(self):
        # The discard authorization covers the immediately following launch
        # attempt; a failed attempt does not restore the bytes, and the
        # failed job never holds a reservation.
        with self._make(report_budget=256) as sup:
            sup.reconcile(0)
            a_id = self._exited_evidence(sup, 192, True)
            bad_id = sup.submit(
                ("/nonexistent/host-supervisor-report-missing",),
                slots=1,
                max_ticks=10,
                report_limit=128,
            )
            sup.reconcile(2)
            self.assertEqual(
                sup._jobs[a_id].result.report_state, "evicted"
            )
            bad = sup.take_result(bad_id)
            self.assertEqual(bad.outcome, "start_error")
            self.assertEqual(bad.report_state, "not_started")
            self.assertEqual(sup._report_reserved(), 0)
            # The evicted evidence stays discarded (no auto-restore).
            self.assertEqual(
                sup.take_result(a_id).report_state, "evicted"
            )

    def test_overflow_terminal_job_retains_no_budget(self):
        with self._make(report_budget=256) as sup:
            sup.reconcile(0)
            overflow_id = sup.submit(
                (sys.executable, "-c", "import sys; sys.stdout.write('z' * 200)"),
                slots=1,
                max_ticks=10,
                report_limit=100,
            )
            self._wait_job_done(sup, 1, overflow_id)
            self.assertEqual(
                sup.take_result(overflow_id).report_state, "overflow"
            )
            self.assertEqual(sup._report_retained(), 0)
            # The whole budget is therefore available again.
            next_id = sup.submit(
                (sys.executable, "-c", _LONG_JOB),
                slots=1,
                max_ticks=100,
                report_limit=256,
            )
            view = sup.reconcile(2)
            self.assertIn(next_id, _running_ids(view))

    def test_zero_byte_terminal_evidence_frees_its_whole_limit(self):
        # A finished report occupies its actual bytes; an empty complete
        # report therefore holds no budget at all.  A later job may reserve
        # the full budget, and the empty evidence must never be flipped to
        # evicted (there was nothing to discard).
        with self._make(report_budget=128) as sup:
            sup.reconcile(0)
            empty_id = sup.submit(
                (sys.executable, "-c", "pass"),
                slots=1,
                max_ticks=10,
                report_limit=128,
                report_discardable=True,
            )
            self._wait_job_done(sup, 1, empty_id)
            self.assertEqual(sup._report_retained(), 0)
            next_id = sup.submit(
                (sys.executable, "-c", _LONG_JOB),
                slots=1,
                max_ticks=100,
                report_limit=128,
            )
            view = sup.reconcile(2)
            self.assertIn(next_id, _running_ids(view))
            # The empty evidence is still delivered intact, exactly once.
            result = sup.take_result(empty_id)
            self.assertEqual(result.report_state, "complete")
            self.assertEqual(result.stdout, b"")
            self.assertEqual(result.stderr, b"")
            self.assertIsNone(sup.take_result(empty_id))

    def test_capture_io_error_is_distinct_from_not_started(self):
        # A capture object that hits a real read failure finalizes as
        # capture_error rather than overflow or not_started.
        capture = _ReportCapture(64)
        r, w = os.pipe()
        os.write(w, b"abcd")
        os.close(w)
        os.close(r)  # reading now raises EBADF
        capture.drain_fd(r, capture.out_buf)
        state, out, err = capture.finalize()
        self.assertEqual(state, "capture_error")
        self.assertIsNone(out)
        self.assertIsNone(err)

    def test_empty_discardable_evidence_is_not_evicted_when_blocked(self):
        # A finished empty discardable report frees nothing.  Once a running
        # job later holds the whole reservation, another capture is short on
        # budget: the empty evidence must stay complete and the job queued.
        with self._make(report_budget=128) as sup:
            sup.reconcile(0)
            empty_id = sup.submit(
                (sys.executable, "-c", "pass"),
                slots=1,
                max_ticks=10,
                report_limit=64,
                report_discardable=True,
            )
            self._wait_job_done(sup, 1, empty_id)
            holder = sup.submit(
                (sys.executable, "-c", _LONG_JOB),
                slots=1,
                max_ticks=100,
                report_limit=128,
            )
            sup.reconcile(2)
            blocked = sup.submit(
                (sys.executable, "-c", _LONG_JOB),
                slots=1,
                max_ticks=100,
                report_limit=64,
            )
            view = sup.reconcile(3)
            self.assertEqual(view.queued, (blocked,))
            self.assertEqual(
                sup._jobs[empty_id].result.report_state, "complete"
            )

    # -- lifecycle ------------------------------------------------------

    def test_close_reaps_capture_children_and_releases_everything(self):
        sup = self._make(report_budget=256)
        view = sup.reconcile(0)
        service_pid = view.service_pid
        job_id = sup.submit(
            (sys.executable, "-c", _LONG_JOB),
            slots=1,
            max_ticks=100,
            report_limit=256,
        )
        view = sup.reconcile(1)
        job_pid = view.running[0].pid
        t0 = time.monotonic()
        sup.close()
        self.assertLess(time.monotonic() - t0, 5.0)  # never hangs
        for pid in (service_pid, job_pid):
            with self.assertRaises(ProcessLookupError):
                os.kill(pid, 0)
        self.assertIsNone(sup.take_result(job_id))
        sup.close()  # idempotent

    def test_take_result_unknown_and_pending_still_return_none(self):
        with self._make(report_budget=64) as sup:
            sup.reconcile(0)
            job_id = sup.submit(
                (sys.executable, "-c", _LONG_JOB),
                slots=1,
                max_ticks=100,
                report_limit=64,
            )
            sup.reconcile(1)
            # Still running: no terminal report yet.
            self.assertIsNone(sup.take_result(job_id))
            self.assertIsNone(sup.take_result(999))
            self.assertIsNone(sup.take_result(True))


if __name__ == "__main__":
    unittest.main()
