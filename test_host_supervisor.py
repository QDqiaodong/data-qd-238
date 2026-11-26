"""End-to-end tests for HostSupervisor.

Real child processes are driven with explicit, monotone ticks.  The only
waiting is polling the supervisor's own process-exit observation (repeated
same-tick reconciliations are legal) or a marker the child watches -- never
a fixed sleep that guesses process state.
"""

import os
import sys
import tempfile
import time
import unittest
from pathlib import Path

from supervisor import (
    HostStatus,
    HostSupervisor,
    JobResult,
    RunningJob,
)

# A service that runs until a trigger file appears, then exits 0.  Even the
# zero exit code is an unplanned exit and must start the backoff.
_SERVICE_WAIT = r"""
import os
import sys
import time

marker = sys.argv[1]
while not os.path.exists(marker):
    time.sleep(0.02)
"""

_LONG_JOB = "import time; time.sleep(300)"
_EXIT_JOB = "import sys; sys.exit(3)"


def _running_ids(view):
    return {j.job_id for j in view.running}


class LoggingHost(HostSupervisor):
    """Records terminal outcomes and the state around service spawns."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.events = []

    def _finish(self, job, outcome, returncode):
        self.events.append((job.job_id, outcome))
        super()._finish(job, outcome, returncode)

    def _start_service(self, now):
        self.events.append(
            (
                "before_start",
                tuple(job.job_id for job in self._running),
                self._used_slots(),
            )
        )
        super()._start_service(now)
        pid = self._service_proc.pid if self._service_proc is not None else None
        self.events.append(("after_start", pid))


class HostSupervisorTest(unittest.TestCase):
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

    # -- helpers --------------------------------------------------------

    def _make(self, **kwargs):
        kwargs.setdefault("total_slots", 5)
        kwargs.setdefault("service_slots", 2)
        kwargs.setdefault("delay", 4)
        kwargs.setdefault("max_delay", 8)
        return LoggingHost(self.service_argv, **kwargs)

    def _wait_view(self, sup, tick, predicate, timeout=5.0):
        """Reconcile at the same tick until the real process state settles."""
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

    def _assert_within_capacity(self, view, total=5):
        used = sum(j.slots for j in view.running)
        if view.service_pid is not None:
            used += 2
        self.assertLessEqual(used, total)

    def _start_service_and_fill_regular(self, sup):
        view = sup.reconcile(0)
        self.assertIsNotNone(view.service_pid)
        old_service_pid = view.service_pid
        n_id = sup.submit(
            (sys.executable, "-c", _LONG_JOB),
            slots=3,
            max_ticks=100,
        )
        view = sup.reconcile(0)
        self.assertEqual(view.queued, ())
        self.assertEqual([j.job_id for j in view.running], [n_id])
        self._assert_within_capacity(view)
        return old_service_pid, n_id

    def _kill_service_and_observe(self, sup, service_pid, tick=10):
        self.trigger.touch()
        view = self._wait_view(sup, tick, lambda v: v.service_pid is None)
        self.assertEqual(view.service_next_start, 14)
        self.assertEqual(view.service_last_failure, "exit")
        # poll() reaps the old child, so its pid is gone.
        with self.assertRaises(ProcessLookupError):
            os.kill(service_pid, 0)
        return view

    # -- required scenario 1 -------------------------------------------

    def test_borrow_admission_gates_the_backoff_gap(self):
        with self._make() as sup:
            service_pid, n_id = self._start_service_and_fill_regular(sup)
            self._kill_service_and_observe(sup, service_pid)

            # Non-interruptible, ticks 5: would end at 15, past the 14
            # restart tick -> must stay queued.
            j1 = sup.submit(
                (sys.executable, "-c", _LONG_JOB),
                slots=2,
                max_ticks=5,
            )
            # Non-interruptible, ticks exactly 4: ends exactly at 14.
            j2 = sup.submit(
                (sys.executable, "-c", _LONG_JOB),
                slots=2,
                max_ticks=4,
            )
            # Interruptible, ticks 10: no finish-by-restart requirement.
            j3 = sup.submit(
                (sys.executable, "-c", _LONG_JOB),
                slots=2,
                max_ticks=10,
                interruptible=True,
            )

            view = sup.reconcile(10)
            running = _running_ids(view)
            self.assertIn(n_id, running)
            # j1 is never admissible; exactly one of j2/j3 starts.
            self.assertNotIn(j1, running)
            self.assertEqual(len(running & {j2, j3}), 1)
            # j1 stays at the head of the queue, in submission order.
            self.assertEqual(view.queued[0], j1)
            started = next(iter(running & {j2, j3}))
            unstarted = j3 if started == j2 else j2
            self.assertIn(unstarted, view.queued)
            self._assert_within_capacity(view)

            # The started job really is a live child with the right deadline.
            info = next(j for j in view.running if j.job_id == started)
            self.assertEqual(info.slots, 2)
            self.assertEqual(info.deadline, 10 + (4 if started == j2 else 10))
            os.kill(info.pid, 0)  # raises if the child is not alive

    def test_queue_order_starts_deadline_fit_borrower_first(self):
        # Pins the implementation's tie choice: with both classes eligible,
        # queue scan starts the earlier-submitted eligible job (j2).
        with self._make() as sup:
            service_pid, n_id = self._start_service_and_fill_regular(sup)
            self._kill_service_and_observe(sup, service_pid)
            j1 = sup.submit(
                (sys.executable, "-c", _LONG_JOB), slots=2, max_ticks=5
            )
            j2 = sup.submit(
                (sys.executable, "-c", _LONG_JOB), slots=2, max_ticks=4
            )
            j3 = sup.submit(
                (sys.executable, "-c", _LONG_JOB),
                slots=2,
                max_ticks=10,
                interruptible=True,
            )
            view = sup.reconcile(10)
            self.assertEqual(
                sorted(j.job_id for j in view.running), sorted([n_id, j2])
            )
            self.assertEqual(view.queued, (j1, j3))

    # -- required scenario 2 -------------------------------------------

    def test_short_borrower_times_out_before_same_tick_restart(self):
        with self._make() as sup:
            service_pid, n_id = self._start_service_and_fill_regular(sup)
            n_pid = next(
                j.pid for j in sup.reconcile(10).running if j.job_id == n_id
            )
            self._kill_service_and_observe(sup, service_pid)
            j1 = sup.submit(
                (sys.executable, "-c", _LONG_JOB), slots=2, max_ticks=5
            )
            j2 = sup.submit(
                (sys.executable, "-c", _LONG_JOB), slots=2, max_ticks=4
            )
            j3 = sup.submit(
                (sys.executable, "-c", _LONG_JOB),
                slots=2,
                max_ticks=10,
                interruptible=True,
            )
            sup.reconcile(10)

            # Keep everything alive until tick 14, then reconcile once.
            view = sup.reconcile(14)
            # j2 reaches its own deadline at 14 and is timed out, not
            # reclaimed for the service; the service restarts this same tick.
            result = sup.take_result(j2)
            self.assertEqual(result.outcome, "timeout")
            self.assertIsInstance(result.returncode, int)
            self.assertIsNotNone(view.service_pid)
            self.assertNotEqual(view.service_pid, service_pid)
            self.assertIsNone(view.service_next_start)
            # N is untouched: same process, still running.
            n_view = next(j for j in view.running if j.job_id == n_id)
            self.assertEqual(n_view.pid, n_pid)
            # j1 still inadmissible; j3 never got its turn (no room).
            self.assertEqual(view.queued, (j1, j3))
            self._assert_within_capacity(view)

            # Ordering proof: j2 was already gone when the service spawned.
            before = [e for e in sup.events if e[0] == "before_start"][-1]
            self.assertNotIn(j2, before[1])
            self.assertIn(n_id, before[1])
            self.assertLessEqual(before[2] + 2, 5)

    def test_interruptible_borrower_is_reclaimed_before_restart(self):
        # Only the interruptible job is eligible: real borrowing plus the
        # preemption path.
        with self._make() as sup:
            service_pid, n_id = self._start_service_and_fill_regular(sup)
            n_pid = next(
                j.pid for j in sup.reconcile(10).running if j.job_id == n_id
            )
            self._kill_service_and_observe(sup, service_pid)
            j1 = sup.submit(
                (sys.executable, "-c", _LONG_JOB), slots=2, max_ticks=5
            )
            j3 = sup.submit(
                (sys.executable, "-c", _LONG_JOB),
                slots=2,
                max_ticks=10,
                interruptible=True,
            )
            view = sup.reconcile(10)
            self.assertEqual(
                sorted(j.job_id for j in view.running), sorted([n_id, j3])
            )
            self.assertEqual(view.queued, (j1,))
            borrower_pid = next(j.pid for j in view.running if j.job_id == j3)

            view = sup.reconcile(14)
            result = sup.take_result(j3)
            self.assertEqual(result.outcome, "reclaimed")
            self.assertIsInstance(result.returncode, int)
            # The borrower was reaped before the new service process spawned.
            with self.assertRaises(ProcessLookupError):
                os.kill(borrower_pid, 0)
            before = [e for e in sup.events if e[0] == "before_start"][-1]
            self.assertNotIn(j3, before[1])
            self.assertIn(n_id, before[1])
            # Service restart happens within this same reconciliation.
            self.assertIsNotNone(view.service_pid)
            self.assertNotEqual(view.service_pid, service_pid)
            n_view = next(j for j in view.running if j.job_id == n_id)
            self.assertEqual(n_view.pid, n_pid)
            self.assertEqual(view.queued, (j1,))
            self._assert_within_capacity(view)

    def test_reclaim_order_is_most_recently_dispatched_first(self):
        # total 6, service 3, regular 3.  N holds the 3 regular slots; two
        # interruptible borrowers (2 then 1 slots) fill the machine to 6.
        sup = LoggingHost(
            self.service_argv,
            total_slots=6,
            service_slots=3,
            delay=4,
            max_delay=8,
        )
        with sup:
            view = sup.reconcile(0)
            service_pid = view.service_pid
            n_id = sup.submit(
                (sys.executable, "-c", _LONG_JOB),
                slots=3,
                max_ticks=100,
            )
            older = sup.submit(
                (sys.executable, "-c", _LONG_JOB),
                slots=2,
                max_ticks=100,
                interruptible=True,
            )
            newer = sup.submit(
                (sys.executable, "-c", _LONG_JOB),
                slots=1,
                max_ticks=100,
                interruptible=True,
            )
            sup.reconcile(0)
            self.trigger.touch()
            self._wait_view(sup, 10, lambda v: v.service_pid is None)
            self.assertEqual(sup.reconcile(10).service_next_start, 14)
            # Backoff gap: both borrowers fit, oldest first.
            view = sup.reconcile(10)
            self.assertEqual(
                [j.job_id for j in view.running], [n_id, older, newer]
            )
            self.assertEqual(sum(j.slots for j in view.running), 6)

            sup.reconcile(14)
            reclaims = [e for e in sup.events if e[1] == "reclaimed"]
            self.assertEqual([e[0] for e in reclaims], [newer, older])
            self.assertEqual(sup.take_result(newer).outcome, "reclaimed")
            self.assertEqual(sup.take_result(older).outcome, "reclaimed")
            restarted = sup.reconcile(14)
            self.assertIsNotNone(restarted.service_pid)
            self.assertNotEqual(restarted.service_pid, service_pid)

    def test_non_borrowed_interruptible_job_is_never_preempted(self):
        # A fills all three regular slots while the service is alive, so it
        # is interruptible but NOT a borrower.  B borrows during the gap.
        # The restart may only reclaim B; A keeps its process.
        with self._make() as sup:
            view = sup.reconcile(0)
            service_pid = view.service_pid
            a_id = sup.submit(
                (sys.executable, "-c", _LONG_JOB),
                slots=3,
                max_ticks=100,
                interruptible=True,
            )
            view = sup.reconcile(0)
            a_pid = view.running[0].pid
            self.trigger.touch()
            self._wait_view(sup, 10, lambda v: v.service_pid is None)
            b_id = sup.submit(
                (sys.executable, "-c", _LONG_JOB),
                slots=2,
                max_ticks=100,
                interruptible=True,
            )
            view = sup.reconcile(10)
            self.assertEqual(
                sorted(j.job_id for j in view.running),
                sorted([a_id, b_id]),
            )

            view = sup.reconcile(14)
            self.assertEqual(sup.take_result(b_id).outcome, "reclaimed")
            self.assertIsNone(sup.take_result(a_id))  # still running
            surviving = next(j for j in view.running if j.job_id == a_id)
            self.assertEqual(surviving.pid, a_pid)
            self.assertIsNotNone(view.service_pid)
            self.assertNotEqual(view.service_pid, service_pid)

    # -- natural exits and deadlines -----------------------------------

    def test_natural_exit_is_settled_and_never_redispatched(self):
        with self._make() as sup:
            sup.reconcile(0)
            job_id = sup.submit(
                (sys.executable, "-c", _EXIT_JOB),
                slots=1,
                max_ticks=100,
            )
            view = self._wait_job_done(sup, 5, job_id)
            self.assertEqual(view.queued, ())
            self.assertNotIn(job_id, _running_ids(view))
            self.assertEqual(sup.take_result(job_id), JobResult("exited", 3))
            # A later reconciliation does not relaunch anything.
            later = sup.reconcile(6)
            self.assertNotIn(job_id, _running_ids(later))
            self.assertEqual(later.queued, ())
            # Results are one-shot.
            self.assertIsNone(sup.take_result(job_id))

    def test_natural_exit_at_deadline_tick_is_not_a_timeout(self):
        with self._make() as sup:
            sup.reconcile(0)
            # Deadline lands on tick 7; the child exits on its own first.
            job_id = sup.submit(
                (sys.executable, "-c", _EXIT_JOB),
                slots=1,
                max_ticks=7,
            )
            sup.reconcile(0)
            # Observe the natural exit while still before the deadline.
            self._wait_job_done(sup, 6, job_id)
            result = sup.take_result(job_id)
            self.assertEqual(result, JobResult("exited", 3))
            # Reaching the deadline tick afterwards changes nothing.
            self.assertIsNone(sup.take_result(job_id))

    def test_exit_observed_at_the_deadline_tick_wins_over_timeout(self):
        # The child waits for a marker, then exits.  Release it and wait until
        # the real child has exited (an unreaped zombie still answers signal
        # 0), so the deadline-tick reconciliation observes the natural exit
        # instead of firing the timeout.
        marker = self.tmp / "go"
        waiter = (
            sys.executable,
            "-c",
            "import os,time,sys\n"
            "while not os.path.exists(sys.argv[1]):\n"
            "    time.sleep(0.01)\n"
            "sys.exit(4)",
            str(marker),
        )
        with self._make() as sup:
            sup.reconcile(0)
            job_id = sup.submit(waiter, slots=1, max_ticks=5)
            view = sup.reconcile(2)  # starts at tick 2, deadline tick 7
            pid = view.running[0].pid
            marker.touch()
            # Wait for the real exit without reconciling (which would reap
            # it early).  On Linux an unreaped child is visible in /proc as a
            # zombie; elsewhere fall back to repeated same-tick observation.
            deadline = time.monotonic() + 5.0
            if os.path.isdir("/proc"):
                proc_stat = f"/proc/{pid}/stat"
                while time.monotonic() < deadline:
                    try:
                        with open(proc_stat) as f:
                            if f.read().split()[2] == "Z":
                                break
                    except FileNotFoundError:
                        break
                    time.sleep(0.005)
                with open(proc_stat) as f:
                    self.assertEqual(f.read().split()[2], "Z")
            else:
                while time.monotonic() < deadline:
                    view = sup.reconcile(7)
                    if job_id not in _running_ids(view):
                        break
                    time.sleep(0.01)
            # The first tick-7 reconcile now observes the natural exit, which
            # takes precedence over the same-tick deadline.
            view = sup.reconcile(7)
            self.assertNotIn(job_id, _running_ids(view))
            self.assertEqual(sup.take_result(job_id), JobResult("exited", 4))

    def test_head_of_queue_does_not_block_eligible_jobs(self):
        with self._make() as sup:
            sup.reconcile(0)
            big = sup.submit(
                (sys.executable, "-c", _LONG_JOB), slots=5, max_ticks=10
            )
            small = sup.submit(
                (sys.executable, "-c", _LONG_JOB), slots=1, max_ticks=10
            )
            # Service is up (2 slots), regular budget is 3: big cannot fit
            # while the service runs, small can.
            view = sup.reconcile(1)
            self.assertEqual([j.job_id for j in view.running], [small])
            self.assertEqual(view.queued, (big,))

    def test_deadline_is_counted_from_actual_start_tick(self):
        with self._make() as sup:
            service_pid, _ = self._start_service_and_fill_regular(sup)
            # Queued while no room exists; queueing must not burn the budget.
            job_id = sup.submit(
                (sys.executable, "-c", _LONG_JOB), slots=2, max_ticks=4
            )
            sup.reconcile(5)
            self.trigger.touch()
            self._wait_view(sup, 10, lambda v: v.service_pid is None)
            view = sup.reconcile(10)
            info = next(j for j in view.running if j.job_id == job_id)
            self.assertEqual(info.deadline, 14)

    # -- backoff, start errors and capacity ----------------------------

    def test_backoff_doubles_up_to_cap_and_start_failures_count(self):
        argv = (sys.executable, "-c", "raise SystemExit(1)")
        with HostSupervisor(
            argv, total_slots=3, service_slots=1, delay=4, max_delay=8
        ) as sup:
            sup.reconcile(0)
            v1 = self._wait_view(sup, 10, lambda v: v.service_pid is None)
            self.assertEqual(v1.service_next_start, 14)
            self.assertEqual(v1.service_last_failure, "exit")
            v2 = self._wait_view(sup, 14, lambda v: v.service_pid is None)
            self.assertEqual(v2.service_next_start, 22)  # 14 + 8 (capped)
            v3 = self._wait_view(sup, 22, lambda v: v.service_pid is None)
            self.assertEqual(v3.service_next_start, 30)  # stays capped at 8

    def test_service_start_error_backs_off_and_gap_stays_usable(self):
        missing = ("/nonexistent/host-supervisor-no-such-bin",)
        with HostSupervisor(
            missing, total_slots=4, service_slots=2, delay=2, max_delay=8
        ) as sup:
            view = sup.reconcile(0)
            self.assertIsNone(view.service_pid)
            self.assertEqual(view.service_last_failure, "start_error")
            self.assertEqual(view.service_next_start, 2)
            # The failed-start backoff still admits a regular job.
            job_id = sup.submit(
                (sys.executable, "-c", _LONG_JOB), slots=2, max_ticks=10
            )
            view = sup.reconcile(1)
            self.assertEqual([j.job_id for j in view.running], [job_id])
            # A second start failure doubles the interval.
            view = sup.reconcile(2)
            self.assertEqual(view.service_last_failure, "start_error")
            self.assertEqual(view.service_next_start, 6)

    def test_job_start_error_records_result_without_using_slots(self):
        with self._make() as sup:
            sup.reconcile(0)
            bad = sup.submit(
                ("/nonexistent/host-supervisor-no-such-job",),
                slots=1,
                max_ticks=10,
            )
            good = sup.submit(
                (sys.executable, "-c", _LONG_JOB), slots=1, max_ticks=10
            )
            view = sup.reconcile(1)
            self.assertEqual(
                sup.take_result(bad), JobResult("start_error", None)
            )
            self.assertEqual([j.job_id for j in view.running], [good])
            self.assertEqual(view.queued, ())

    # -- views, validation, capacity bookkeeping and close -------------

    def test_view_is_read_only_and_carries_the_documented_fields(self):
        with self._make() as sup:
            sup.reconcile(0)
            job_id = sup.submit(
                (sys.executable, "-c", _LONG_JOB), slots=2, max_ticks=9
            )
            view = sup.reconcile(3)
            self.assertIsInstance(view, HostStatus)
            self.assertIsInstance(view.running[0], RunningJob)
            self.assertEqual(view.running[0].job_id, job_id)
            self.assertEqual(view.running[0].deadline, 12)
            with self.assertRaises(AttributeError):
                view.service_pid = -1
            with self.assertRaises(TypeError):
                view.running[0] = None

    def test_take_result_unknown_ids_return_none(self):
        with self._make() as sup:
            self.assertIsNone(sup.take_result(0))
            self.assertIsNone(sup.take_result(-3))
            self.assertIsNone(sup.take_result(999))
            self.assertIsNone(sup.take_result(True))

    def test_overflow_at_65_jobs_and_taking_results_frees_capacity(self):
        with self._make() as sup:
            # The first job exits on its own, so its result can be taken.
            first = sup.submit(
                (sys.executable, "-c", _EXIT_JOB), slots=1, max_ticks=10
            )
            for _ in range(63):
                sup.submit(
                    (sys.executable, "-c", _LONG_JOB),
                    slots=1,
                    max_ticks=10,
                )
            with self.assertRaises(OverflowError):
                sup.submit(
                    (sys.executable, "-c", _LONG_JOB),
                    slots=1,
                    max_ticks=10,
                )
            # Nothing was enqueued by the rejected call.
            self.assertEqual(len(sup._jobs), 64)
            self._wait_job_done(sup, 0, first)
            self.assertIsNotNone(sup.take_result(first))
            new_id = sup.submit(
                (sys.executable, "-c", _LONG_JOB), slots=1, max_ticks=10
            )
            self.assertIsInstance(new_id, int)

    def test_invalid_constructor_and_submit_arguments(self):
        ok = self.service_argv
        with self.assertRaises(ValueError):
            HostSupervisor(ok, total_slots=1, service_slots=1)
        with self.assertRaises(ValueError):
            HostSupervisor(ok, total_slots=17, service_slots=1)
        with self.assertRaises(ValueError):
            HostSupervisor(ok, total_slots=5, service_slots=5)
        with self.assertRaises(ValueError):
            HostSupervisor(ok, total_slots=5, service_slots=0)
        with self.assertRaises(ValueError):
            HostSupervisor(ok, total_slots=5, service_slots=2, delay=0)
        with self.assertRaises(ValueError):
            HostSupervisor(ok, total_slots=5, service_slots=2, delay=5, max_delay=4)
        # Booleans are not accepted as numeric arguments.
        with self.assertRaises(ValueError):
            HostSupervisor(ok, total_slots=True, service_slots=1)
        with self.assertRaises(ValueError):
            HostSupervisor(ok, total_slots=5, service_slots=True)
        with self.assertRaises(ValueError):
            HostSupervisor(ok, total_slots=5, service_slots=2, delay=True)
        with self.assertRaises(ValueError):
            HostSupervisor((), total_slots=3, service_slots=1)
        with self.assertRaises(ValueError):
            HostSupervisor(
                ("prog", "bad\0arg"), total_slots=3, service_slots=1
            )

        with HostSupervisor(ok, total_slots=4, service_slots=2) as sup:
            with self.assertRaises(ValueError):
                sup.submit(ok, slots=0, max_ticks=1)
            with self.assertRaises(ValueError):
                sup.submit(ok, slots=5, max_ticks=1)
            with self.assertRaises(ValueError):
                sup.submit(ok, slots=1, max_ticks=0)
            with self.assertRaises(ValueError):
                sup.submit(ok, slots=1, max_ticks=10001)
            with self.assertRaises(ValueError):
                sup.submit(ok, slots=True, max_ticks=1)
            with self.assertRaises(ValueError):
                sup.submit(ok, slots=1, max_ticks=True)
            with self.assertRaises(ValueError):
                sup.submit(ok, slots=1, max_ticks=1, interruptible=1)
            with self.assertRaises(ValueError):
                sup.submit(("prog", "bad\0"), slots=1, max_ticks=1)
            self.assertEqual(sup._jobs, {})

    def test_invalid_ticks_are_rejected_without_state_change(self):
        with self._make() as sup:
            sup.reconcile(5)
            with self.assertRaises(ValueError):
                sup.reconcile(4)
            with self.assertRaises(ValueError):
                sup.reconcile(-1)
            with self.assertRaises(ValueError):
                sup.reconcile(5.0)  # type: ignore[arg-type]
            # Equal ticks remain legal.
            sup.reconcile(5)

    def test_close_reaps_everything_and_is_idempotent(self):
        sup = self._make()
        view = sup.reconcile(0)
        service_pid = view.service_pid
        job_id = sup.submit(
            (sys.executable, "-c", _LONG_JOB), slots=1, max_ticks=100
        )
        view = sup.reconcile(0)
        job_pid = view.running[0].pid
        sup.close()
        for pid in (service_pid, job_pid):
            with self.assertRaises(ProcessLookupError):
                os.kill(pid, 0)
        with self.assertRaises(RuntimeError):
            sup.reconcile(1)
        with self.assertRaises(RuntimeError):
            sup.submit(
                (sys.executable, "-c", _LONG_JOB), slots=1, max_ticks=1
            )
        self.assertIsNone(sup.take_result(job_id))
        sup.close()  # idempotent

    def test_context_manager_closes_on_exit(self):
        sup = self._make()
        with sup:
            view = sup.reconcile(0)
            pid = view.service_pid
        with self.assertRaises(ProcessLookupError):
            os.kill(pid, 0)
        with self.assertRaises(RuntimeError):
            sup.reconcile(1)


if __name__ == "__main__":
    unittest.main()
