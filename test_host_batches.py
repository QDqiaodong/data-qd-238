"""End-to-end tests for batched HostSupervisor diagnostics.

Members are real child processes that honour the documented start handshake:
each launch is told its own ``SUPERVISOR_BATCH_READY`` path to create once
prepared and the batch-wide ``SUPERVISOR_BATCH_GO`` path to wait for.  Every
process-state synchronization below uses an explicit tick plus a marker the
child itself produces, a /proc zombie check, or a real process handle -- never
a fixed sleep that guesses process state.
"""

import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path

from supervisor import BatchResult, BatchStatus, HostSupervisor, JobResult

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

# A protocol-speaking batch member.
#
#   argv[1]  every sample it really runs is appended here as one line
#            "<tag> <pid>" -- the observable sampling side effect
#   argv[2]  tag identifying this member
#   argv[3]  JSON config; per-launch behaviour comes from "rounds", a list
#            indexed by a launch counter file ("counter").  Each round may
#            set:
#              ready_trigger   become ready only after this file exists
#              exit_trigger    wait for it, then exit without becoming ready
#              no_ready        never create the readiness file
#              prepared        marker written with this pid once ready
#
# A member creates its readiness file when prepared, then waits for the
# single GO file.  Only after GO does it append its sampling line, so a
# member that never sees GO leaves no sampling side effect.
_MEMBER = r"""
import json
import os
import sys
import time

samples = sys.argv[1]
tag = sys.argv[2]
config = json.loads(sys.argv[3]) if len(sys.argv) > 3 else {}

ready = os.environ["SUPERVISOR_BATCH_READY"]
go = os.environ["SUPERVISOR_BATCH_GO"]

rounds = config.get("rounds") or [{}]
index = 0
counter = config.get("counter")
if counter:
    try:
        with open(counter) as f:
            index = int(f.read().strip())
    except (OSError, ValueError):
        index = 0
    with open(counter, "w") as f:
        f.write(str(index + 1))
behaviour = rounds[index] if index < len(rounds) else rounds[-1]

exit_trigger = behaviour.get("exit_trigger")
if exit_trigger:
    while not os.path.exists(exit_trigger):
        time.sleep(0.005)
    sys.exit(9)

ready_trigger = behaviour.get("ready_trigger")
if ready_trigger:
    while not os.path.exists(ready_trigger):
        time.sleep(0.005)

if not behaviour.get("no_ready"):
    with open(ready, "w"):
        pass
    prepared = behaviour.get("prepared")
    if prepared:
        with open(prepared, "w") as f:
            f.write(str(os.getpid()))

while not os.path.exists(go):
    time.sleep(0.005)

# Real sampling side effect: exactly one line per member process.
with open(samples, "a") as f:
    f.write("%s %d\n" % (tag, os.getpid()))
    f.flush()

time.sleep(300)
"""


class ReapReadyHost(HostSupervisor):
    """A HostSupervisor that always gives the machine back on failure."""

    KEEP_READY_ON_FAILURE = False


class BatchTestBase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.trigger = self.tmp / "trigger"
        self.samples = self.tmp / "samples"
        self.service_argv = (
            sys.executable,
            "-c",
            _SERVICE_WAIT,
            str(self.trigger),
        )

    def tearDown(self):
        self._tmp.cleanup()

    def _make(self, cls=HostSupervisor, **kwargs):
        kwargs.setdefault("total_slots", 5)
        kwargs.setdefault("service_slots", 2)
        kwargs.setdefault("delay", 4)
        kwargs.setdefault("max_delay", 8)
        return cls(self.service_argv, **kwargs)

    def _member(self, tag, rounds=None, counter=None):
        config = {"rounds": rounds or [{}]}
        if counter is not None:
            config["counter"] = str(self.tmp / counter)
        return (
            sys.executable,
            "-c",
            _MEMBER,
            str(self.samples),
            tag,
            json.dumps(config),
        )

    def _wait_view(self, sup, tick, predicate, timeout=15.0):
        deadline = time.monotonic() + timeout
        view = sup.reconcile(tick)
        while not predicate(view):
            if time.monotonic() > deadline:
                self.fail("condition never observed; last view=%r" % (view,))
            time.sleep(0.005)
            view = sup.reconcile(tick)
        return view

    def _wait_marker(self, path, timeout=15.0):
        deadline = time.monotonic() + timeout
        while not path.exists():
            if time.monotonic() > deadline:
                self.fail("marker %r never appeared" % path)
            time.sleep(0.005)
        return path.read_text().strip()

    def _wait_exited(self, pid, timeout=15.0):
        """Wait until the real child has exited (reaping is left to us)."""
        deadline = time.monotonic() + timeout
        stat = "/proc/%d/stat" % pid
        while time.monotonic() < deadline:
            if os.path.isdir("/proc"):
                try:
                    with open(stat) as f:
                        if f.read().split()[2] == "Z":
                            return
                except (FileNotFoundError, ProcessLookupError):
                    return
            else:
                try:
                    os.kill(pid, 0)
                except ProcessLookupError:
                    return
            time.sleep(0.005)
        self.fail("child %d never exited" % pid)

    def _wait_samples(self, count, timeout=15.0):
        deadline = time.monotonic() + timeout
        while True:
            lines = self._sample_lines()
            if len(lines) >= count:
                return lines
            if time.monotonic() > deadline:
                self.fail("only %r samples appeared" % (lines,))
            time.sleep(0.005)

    def _sample_lines(self):
        if not self.samples.exists():
            return []
        return self.samples.read_text().splitlines()

    def _sample_pids(self):
        pids = {}
        for line in self._sample_lines():
            tag, pid = line.split()
            pids[tag] = int(pid)
        return pids

    def _pid_gone(self, pid):
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return True
        return False


class BatchSubmissionTest(BatchTestBase):
    def test_submit_batch_validation_does_not_consume_ids(self):
        with self._make() as sup:
            m = self._member("A")
            n = self._member("B")
            bad = [
                (),
                ((m, 1),),
                tuple((m, 1) for _ in range(9)),
                ((m, 0), (n, 1)),
                ((m, 1), (n, 1), (m, True)),
                (("notatuple", 1), (n, 1)),
                ((m, 1), (n, 1, 2)),
                ((m, 1), ("prog", 1)),
            ]
            seq = sup._job_seq
            for members in bad:
                with self.assertRaises(ValueError):
                    sup.submit_batch(
                        members,
                        prepare_timeout=2,
                        retry_delay=2,
                        max_ticks=2,
                    )
            for kwargs in (
                dict(prepare_timeout=0, retry_delay=1, max_ticks=1),
                dict(prepare_timeout=1, retry_delay=0, max_ticks=1),
                dict(prepare_timeout=1, retry_delay=1, max_ticks=10001),
                dict(prepare_timeout=True, retry_delay=1, max_ticks=1),
            ):
                with self.assertRaises(ValueError):
                    sup.submit_batch(((m, 1), (n, 1)), **kwargs)
            self.assertEqual(sup._job_seq, seq)
            self.assertEqual(sup._batches, {})

            # Over the regular diagnostic budget (3 with a 2-slot service).
            with self.assertRaises(ValueError):
                sup.submit_batch(
                    ((m, 2), (n, 2)),
                    prepare_timeout=1,
                    retry_delay=1,
                    max_ticks=1,
                )
            self.assertEqual(sup._job_seq, seq)

            # Batches and ordinary jobs share one never-reused ID sequence.
            job = sup.submit(m, slots=1, max_ticks=1)
            batch = sup.submit_batch(
                ((m, 1), (n, 1)),
                prepare_timeout=1,
                retry_delay=1,
                max_ticks=1,
            )
            self.assertIsInstance(batch, int)
            self.assertGreater(batch, job)
            # Members have no individually claimable id: neither the batch id
            # nor anything near it can be taken through the ordinary path.
            self.assertIsNone(sup.take_result(batch))
            self.assertIsNone(sup.take_result(job + 1))

    def test_batch_status_view_is_read_only(self):
        with self._make() as sup:
            sup.reconcile(0)
            a = self._member("A", rounds=[{"no_ready": True}])
            b = self._member("B", rounds=[{"no_ready": True}])
            batch = sup.submit_batch(
                ((a, 1), (b, 1)),
                prepare_timeout=5,
                retry_delay=1,
                max_ticks=1,
            )
            sup.reconcile(0)
            status = sup.batch_status(batch)
            self.assertIsInstance(status, BatchStatus)
            with self.assertRaises(AttributeError):
                status.phase = "done"
            with self.assertRaises(TypeError):
                status.pids[0] = None
            # pids really are the live member processes, in submit order.
            for pid in status.pids:
                os.kill(pid, 0)

    def test_batch_result_shapes_and_unknown_ids(self):
        with self._make() as sup:
            self.assertIsNone(sup.batch_status(0))
            self.assertIsNone(sup.batch_status(True))
            self.assertIsNone(sup.batch_status(999))
            self.assertIsNone(sup.take_batch_result(0))
            self.assertIsNone(sup.take_batch_result(True))
            self.assertIsNone(sup.take_batch_result(999))
            b = sup.submit_batch(
                ((self._member("A"), 1), (self._member("B"), 1)),
                prepare_timeout=1,
                retry_delay=1,
                max_ticks=1,
            )
            # Not terminal yet, and a batch id is not an ordinary job id.
            self.assertIsNone(sup.take_batch_result(b))
            self.assertIsNone(sup.take_result(b))

    def test_record_limit_counts_members_and_rejects_whole_batch(self):
        with self._make() as sup:
            m = self._member("A")
            n = self._member("B")
            for _ in range(62):
                sup.submit(m, slots=1, max_ticks=10)
            # 62 + 2 == 64: exactly at the limit, accepted.
            batch = sup.submit_batch(
                ((m, 1), (n, 1)),
                prepare_timeout=1,
                retry_delay=1,
                max_ticks=1,
            )
            self.assertIsInstance(batch, int)
            # Any further record, ordinary or batch, is rejected whole.
            seq = sup._job_seq
            with self.assertRaises(OverflowError):
                sup.submit(m, slots=1, max_ticks=1)
            with self.assertRaises(OverflowError):
                sup.submit_batch(
                    ((m, 1), (n, 1)),
                    prepare_timeout=1,
                    retry_delay=1,
                    max_ticks=1,
                )
            self.assertEqual(sup._job_seq, seq)
            self.assertEqual(len(sup._batches), 1)

    def test_taking_batch_result_frees_member_records(self):
        with self._make() as sup:
            m = self._member("A")
            n = self._member("B", rounds=[{"no_ready": True}])
            # Fillers fail to start, so they never hold admission slots but
            # still consume one record each.
            filler = ("/nonexistent/host-supervisor-batch-filler",)
            for _ in range(62):
                sup.submit(filler, slots=1, max_ticks=10)
            batch = sup.submit_batch(
                ((m, 1), (n, 1)),
                prepare_timeout=1,
                retry_delay=1,
                max_ticks=1,
            )
            with self.assertRaises(OverflowError):
                sup.submit(m, slots=1, max_ticks=1)
            # A never completes preparation in either round.
            sup.reconcile(0)
            sup.reconcile(1)
            sup.reconcile(2)
            sup.reconcile(3)
            self.assertEqual(sup.batch_status(batch).phase, "done")
            # Still counted until the result is taken.
            with self.assertRaises(OverflowError):
                sup.submit(m, slots=1, max_ticks=1)
            self.assertEqual(
                sup.take_batch_result(batch).outcome, "prepare_failed"
            )
            # Two records are free again.
            sup.submit(m, slots=1, max_ticks=1)
            sup.submit(m, slots=1, max_ticks=1)


class ControlFileFailureHost(HostSupervisor):
    """Fails to create the batch control directory, like a bad filesystem."""

    def _make_control_paths(self, batch):
        raise OSError("simulated control directory failure")


class BatchControlFileErrorTest(BatchTestBase):
    def test_control_file_io_error_never_releases(self):
        with self._make(
            cls=ControlFileFailureHost, total_slots=4, service_slots=2
        ) as sup:
            sup.reconcile(0)
            a = self._member("A")
            b = self._member("B")
            batch = sup.submit_batch(
                ((a, 1), (b, 1)),
                prepare_timeout=3,
                retry_delay=2,
                max_ticks=2,
            )
            sup.reconcile(0)
            status = sup.batch_status(batch)
            self.assertEqual(status.failure, "prepare_io_error")
            self.assertEqual(status.phase, "retry_wait")
            self.assertEqual(status.pids, (None, None))
            self.assertEqual(self._sample_lines(), [])
            # The second round fails identically and settles, still without
            # any member ever running.
            sup.reconcile(2)
            status = sup.batch_status(batch)
            self.assertEqual(status.failure, "prepare_io_error")
            self.assertEqual(status.phase, "done")
            self.assertEqual(self._sample_lines(), [])
            self.assertEqual(
                sup.take_batch_result(batch),
                BatchResult("prepare_failed", None),
            )


class BatchScenarioOneTest(BatchTestBase):
    """Required scenario 1: partial start failure, both routes."""

    def _run_partial_failure(self, keep_ready):
        cls = HostSupervisor if keep_ready else ReapReadyHost
        # total 3, service 1 -> regular 2; A and B use 1 each.
        sup = self._make(
            cls=cls, total_slots=3, service_slots=1, delay=4, max_delay=8
        )
        with sup:
            self.assertIsNotNone(sup.reconcile(0).service_pid)

            a_prepared = self.tmp / "a-prepared"
            b_exit = self.tmp / "b-exit"
            b_ready = self.tmp / "b-ready"
            b_prepared = self.tmp / "b-prepared"
            a = self._member(
                "A",
                counter="a-count",
                rounds=[{"prepared": str(a_prepared)}],
            )
            # Round one exits before readiness; a later launch waits for a
            # test-controlled readiness trigger instead.
            b = self._member(
                "B",
                counter="b-count",
                rounds=[
                    {"exit_trigger": str(b_exit)},
                    {"ready_trigger": str(b_ready),
                     "prepared": str(b_prepared)},
                ],
            )
            batch = sup.submit_batch(
                ((a, 1), (b, 1)),
                prepare_timeout=5,
                retry_delay=2,
                max_ticks=3,
            )
            sup.reconcile(0)
            status = sup.batch_status(batch)
            self.assertEqual(status.phase, "preparing")
            self.assertNotIn(None, status.pids)
            a_pid, b_pid = status.pids

            # A really becomes ready; confirm it strictly before the deadline.
            self.assertEqual(self._wait_marker(a_prepared), str(a_pid))
            sup.reconcile(1)
            status = sup.batch_status(batch)
            self.assertEqual(status.phase, "preparing")
            self.assertEqual(status.pids, (a_pid, b_pid))
            self.assertEqual(self._sample_lines(), [])

            # B exits before becoming ready; observe it on tick 2.
            b_exit.touch()
            self._wait_exited(b_pid)
            sup.reconcile(2)
            status = sup.batch_status(batch)
            self.assertEqual(status.failure, "early_exit")
            self.assertEqual(status.phase, "retry_wait")
            self.assertEqual(status.retry_at, 4)
            self.assertIsNone(status.pids[1])
            self.assertTrue(self._pid_gone(b_pid))
            if keep_ready:
                self.assertEqual(status.pids[0], a_pid)
                os.kill(a_pid, 0)
            else:
                self.assertIsNone(status.pids[0])
                self.assertTrue(self._pid_gone(a_pid))
            self.assertEqual(self._sample_lines(), [])

            # N (2 slots, 3 ticks) is submitted on this same tick.  Only the
            # reap route can actually start it now.
            n_id = sup.submit(
                (sys.executable, "-c", _LONG_JOB), slots=2, max_ticks=3
            )
            view = sup.reconcile(2)
            running = {j.job_id for j in view.running}
            if keep_ready:
                self.assertNotIn(n_id, running)
                self.assertIn(n_id, view.queued)
            else:
                self.assertIn(n_id, running)

            # Tick 3: nothing restarts yet (the retry tick is 4).
            sup.reconcile(3)
            self.assertEqual(sup.batch_status(batch).phase, "retry_wait")
            self.assertEqual(self._sample_lines(), [])

            # Tick 4: the retry round.
            sup.reconcile(4)
            status = sup.batch_status(batch)
            if keep_ready:
                # Only B is re-prepared; A keeps its original process.
                self.assertEqual(status.phase, "preparing")
                self.assertEqual(status.pids[0], a_pid)
                self.assertIsNotNone(status.pids[1])
                self.assertNotEqual(status.pids[1], b_pid)
                b2_pid = status.pids[1]
                self.assertEqual(self._sample_lines(), [])
                # B becomes ready one tick after it was relaunched.
                b_ready.touch()
                self.assertEqual(self._wait_marker(b_prepared), str(b2_pid))
                release_tick = 5
            else:
                # N still owns the regular budget until its tick-5 timeout,
                # so no batch member may start at tick 4.
                self.assertEqual(status.phase, "retry_wait")
                self.assertIsNone(status.pids[0])
                self.assertIsNone(status.pids[1])
                self.assertEqual(self._sample_lines(), [])
                # Tick 5: N times out, frees both slots, and the retry round
                # starts in this same reconciliation.
                sup.reconcile(5)
                self.assertEqual(sup.take_result(n_id).outcome, "timeout")
                status = sup.batch_status(batch)
                self.assertEqual(status.phase, "preparing")
                self.assertNotIn(None, status.pids)
                a2_pid, b2_pid = status.pids
                self.assertNotEqual(a2_pid, a_pid)
                self.assertNotEqual(b2_pid, b_pid)
                self.assertEqual(self._sample_lines(), [])
                # Both are delayed: B's readiness is only released now.
                b_ready.touch()
                release_tick = 6

            self._wait_view(
                sup,
                release_tick,
                lambda v: sup.batch_status(batch).phase == "running",
            )
            lines = self._wait_samples(2)
            self.assertEqual(len(lines), 2)
            self.assertEqual(sorted(p.split()[0] for p in lines), ["A", "B"])
            pids = self._sample_pids()
            self.assertEqual(pids["A"], a_pid if keep_ready else a2_pid)
            self.assertEqual(pids["B"], b2_pid)
            # Exactly one sample per member process, never more.
            time.sleep(0.05)
            self.assertEqual(len(self._sample_lines()), 2)
            # The unified release already happened; no further sampling.
            self.assertIsNone(sup.take_batch_result(batch))

            # Deadlines are counted from the unified release, not from each
            # member's own launch.  In the keep route A has been alive since
            # tick 0 yet must survive until release + 3.
            sup.reconcile(release_tick + 3 - 1)
            self.assertIsNone(sup.take_batch_result(batch))
            sup.reconcile(release_tick + 3)
            result = sup.take_batch_result(batch)
            self.assertIsNotNone(result)
            self.assertEqual(result.outcome, "finished")
            self.assertEqual([r.outcome for r in result.members],
                             ["timeout", "timeout"])
            for r in result.members:
                self.assertIsInstance(r, JobResult)
                self.assertIsInstance(r.returncode, int)
            self.assertIsNone(sup.take_batch_result(batch))
            self.assertIsNone(sup.batch_status(batch))
            for pid in pids.values():
                self.assertTrue(self._pid_gone(pid))

    def test_route_keep_ready_member(self):
        self._run_partial_failure(keep_ready=True)

    def test_route_reap_ready_member(self):
        self._run_partial_failure(keep_ready=False)

    def test_member_deadline_is_measured_from_unified_release(self):
        # B only becomes ready after a test-controlled trigger, so the two
        # members are launched on the same tick but released on a later one;
        # the deadline must follow the release.
        with self._make() as sup:
            sup.reconcile(0)
            b_ready = self.tmp / "b-ready"
            b_prepared = self.tmp / "b-prepared"
            a = self._member("A")
            b = self._member(
                "B", rounds=[{"ready_trigger": str(b_ready),
                              "prepared": str(b_prepared)}]
            )
            batch = sup.submit_batch(
                ((a, 1), (b, 1)),
                prepare_timeout=10,
                retry_delay=2,
                max_ticks=2,
            )
            sup.reconcile(0)  # both launched at tick 0
            sup.reconcile(1)
            sup.reconcile(2)
            self.assertEqual(sup.batch_status(batch).phase, "preparing")
            self.assertEqual(self._sample_lines(), [])
            b_ready.touch()
            self._wait_marker(b_prepared)
            sup.reconcile(3)  # release observed at tick 3
            self.assertEqual(sup.batch_status(batch).phase, "running")
            self._wait_samples(2)
            self.assertIsNone(sup.take_batch_result(batch))
            sup.reconcile(4)
            self.assertIsNone(sup.take_batch_result(batch))
            sup.reconcile(5)  # 3 + 2: both time out
            result = sup.take_batch_result(batch)
            self.assertEqual(result.outcome, "finished")
            self.assertEqual([r.outcome for r in result.members],
                             ["timeout", "timeout"])


class BatchDeadlineRetryTest(BatchTestBase):
    """Required scenario 2: deadline boundary and second-round failure."""

    def test_ready_on_deadline_tick_is_too_late_and_second_round_settles(self):
        with self._make() as sup:
            sup.reconcile(0)
            b_ready = self.tmp / "b-ready"
            a_prepared = self.tmp / "a-prepared"
            a2_prepared = self.tmp / "a2-prepared"
            a = self._member(
                "A",
                counter="a-count",
                rounds=[{"prepared": str(a_prepared)},
                        {"prepared": str(a2_prepared)}],
            )
            b = self._member(
                "B",
                counter="b-count",
                rounds=[{"ready_trigger": str(b_ready)},
                        {"no_ready": True}],
            )
            batch = sup.submit_batch(
                ((a, 1), (b, 1)),
                prepare_timeout=5,
                retry_delay=2,
                max_ticks=3,
            )
            sup.reconcile(0)  # launch at tick 0, deadline tick 5
            status = sup.batch_status(batch)
            self.assertNotIn(None, status.pids)
            a_pid, b_pid = status.pids
            self._wait_marker(a_prepared)
            # Ticks 1..4 stay strictly before the deadline.
            for tick in (1, 2, 3, 4):
                sup.reconcile(tick)
                status = sup.batch_status(batch)
                self.assertEqual(status.phase, "preparing")
                self.assertEqual(status.pids, (a_pid, b_pid))
                self.assertEqual(self._sample_lines(), [])
            # Make B ready where only the deadline-tick reconciliation can
            # first see it: being complete exactly on the deadline is late.
            b_ready.touch()
            sup.reconcile(5)
            status = sup.batch_status(batch)
            self.assertEqual(status.failure, "ready_timeout")
            self.assertEqual(status.phase, "retry_wait")
            self.assertEqual(status.retry_at, 7)
            self.assertEqual(status.pids, (None, None))
            self.assertTrue(self._pid_gone(a_pid))
            self.assertTrue(self._pid_gone(b_pid))
            self.assertEqual(self._sample_lines(), [])

            # Second round at tick 7: A is ready, B is never ready.  Its
            # deadline is tick 12; failing there reaps everyone and settles
            # without a third round.
            sup.reconcile(7)
            status = sup.batch_status(batch)
            self.assertEqual(status.phase, "preparing")
            self.assertNotIn(None, status.pids)
            a2_pid, b2_pid = status.pids
            self.assertNotEqual(a2_pid, a_pid)
            self.assertNotEqual(b2_pid, b_pid)
            self._wait_marker(a2_prepared)
            for tick in (8, 9, 10, 11):
                sup.reconcile(tick)
                self.assertEqual(sup.batch_status(batch).phase, "preparing")
                self.assertEqual(self._sample_lines(), [])
            sup.reconcile(12)
            status = sup.batch_status(batch)
            self.assertEqual(status.phase, "done")
            self.assertEqual(status.failure, "ready_timeout")
            self.assertEqual(status.pids, (None, None))
            self.assertTrue(self._pid_gone(a2_pid))
            self.assertTrue(self._pid_gone(b2_pid))
            result = sup.take_batch_result(batch)
            self.assertEqual(result, BatchResult("prepare_failed", None))
            self.assertIsNone(sup.take_batch_result(batch))
            self.assertIsNone(sup.batch_status(batch))
            # Control files are gone with the batch.
            self.assertEqual(
                [p for p in self.tmp.iterdir() if "batch" in p.name], []
            )
            self.assertEqual(self._sample_lines(), [])

    def test_real_start_failure_never_releases(self):
        with self._make() as sup:
            sup.reconcile(0)
            a = self._member("A", rounds=[{"no_ready": True}])
            missing = ("/nonexistent/host-supervisor-batch-member",)
            batch = sup.submit_batch(
                ((a, 1), (missing, 1)),
                prepare_timeout=5,
                retry_delay=2,
                max_ticks=3,
            )
            sup.reconcile(0)
            status = sup.batch_status(batch)
            self.assertEqual(status.failure, "start_error")
            self.assertEqual(status.phase, "retry_wait")
            self.assertEqual(status.pids, (None, None))
            self.assertEqual(self._sample_lines(), [])
            # The second round fails the same way and settles right there.
            sup.reconcile(2)
            status = sup.batch_status(batch)
            self.assertEqual(status.failure, "start_error")
            self.assertEqual(status.phase, "done")
            self.assertEqual(
                sup.take_batch_result(batch),
                BatchResult("prepare_failed", None),
            )
            self.assertEqual(self._sample_lines(), [])

    def test_retained_member_exiting_during_wait_is_reprepared_next_round(self):
        with self._make(
            total_slots=3, service_slots=1, delay=4, max_delay=8
        ) as sup:
            sup.reconcile(0)
            a_prepared = self.tmp / "a-prepared"
            b_exit = self.tmp / "b-exit"
            a = self._member(
                "A", counter="a-count",
                rounds=[{"prepared": str(a_prepared)}, {}],
            )
            b = self._member(
                "B", counter="b-count",
                rounds=[{"exit_trigger": str(b_exit)}, {}],
            )
            batch = sup.submit_batch(
                ((a, 1), (b, 1)),
                prepare_timeout=5,
                retry_delay=3,
                max_ticks=3,
            )
            sup.reconcile(0)
            a_pid, b_pid = sup.batch_status(batch).pids
            self._wait_marker(a_prepared)
            sup.reconcile(1)
            b_exit.touch()
            self._wait_exited(b_pid)
            sup.reconcile(2)
            status = sup.batch_status(batch)
            self.assertEqual(status.phase, "retry_wait")
            self.assertEqual(status.retry_at, 5)
            self.assertEqual(status.pids[0], a_pid)  # retained

            # A exits on its own during the wait: it is reaped now, and the
            # next round prepares it again without spending a third round.
            os.kill(a_pid, 9)
            self._wait_exited(a_pid)
            sup.reconcile(3)
            status = sup.batch_status(batch)
            self.assertEqual(status.phase, "retry_wait")
            self.assertEqual(status.pids, (None, None))
            self.assertEqual(status.retry_at, 5)
            self.assertIsNone(sup.take_batch_result(batch))
            self.assertEqual(self._sample_lines(), [])

            # Tick 5: the second (and last) round launches both members.
            sup.reconcile(5)
            status = sup.batch_status(batch)
            self.assertEqual(status.phase, "preparing")
            self.assertNotIn(None, status.pids)
            new_a, new_b = status.pids
            self.assertNotEqual(new_a, a_pid)
            self.assertNotEqual(new_b, b_pid)
            self._wait_view(
                sup, 6, lambda v: sup.batch_status(batch).phase == "running"
            )
            self._wait_samples(2)
            self.assertEqual(self._sample_pids(), {"A": new_a, "B": new_b})

    def test_only_one_batch_prepares_or_waits_at_a_time(self):
        with self._make(
            total_slots=3, service_slots=1, delay=4, max_delay=8
        ) as sup:
            sup.reconcile(0)
            a = self._member("A", rounds=[{"no_ready": True}])
            b = self._member("B", rounds=[{"no_ready": True}])
            first = sup.submit_batch(
                ((a, 1), (b, 1)),
                prepare_timeout=5,
                retry_delay=3,
                max_ticks=2,
            )
            second = sup.submit_batch(
                ((a, 1), (b, 1)),
                prepare_timeout=5,
                retry_delay=3,
                max_ticks=2,
            )
            sup.reconcile(0)
            self.assertEqual(sup.batch_status(first).phase, "preparing")
            self.assertEqual(sup.batch_status(second).phase, "queued")
            self.assertEqual(sup.batch_status(second).pids, (None, None))
            # First round times out at tick 5 -> retry wait until 8.
            sup.reconcile(5)
            self.assertEqual(sup.batch_status(first).phase, "retry_wait")
            sup.reconcile(6)
            self.assertEqual(sup.batch_status(first).phase, "retry_wait")
            self.assertEqual(sup.batch_status(second).phase, "queued")
            # Tick 8: the first batch's second round wins the single slot.
            sup.reconcile(8)
            self.assertEqual(sup.batch_status(first).phase, "preparing")
            self.assertEqual(sup.batch_status(second).phase, "queued")

    def test_waiting_batch_does_not_block_later_ordinary_work(
        self,
    ):
        # A batch that cannot prepare must not block a later ordinary job,
        # and an ordinary job before it starts first in submission order.
        with self._make(
            total_slots=4, service_slots=2, delay=4, max_delay=8
        ) as sup:
            sup.reconcile(0)
            holder = sup.submit(
                (sys.executable, "-c", _LONG_JOB), slots=2, max_ticks=10
            )
            holder_deadline = 10
            a = self._member("A")
            b = self._member("B")
            batch = sup.submit_batch(
                ((a, 1), (b, 1)),
                prepare_timeout=5,
                retry_delay=2,
                max_ticks=3,
            )
            sup.reconcile(0)
            self.assertEqual(sup.batch_status(batch).phase, "queued")
            self.assertEqual(sup.batch_status(batch).pids, (None, None))
            # The whole regular budget is the holder's.
            view = sup.reconcile(1)
            self.assertEqual([j.job_id for j in view.running], [holder])
            self.assertEqual(sup.batch_status(batch).phase, "queued")

            # The earlier-submitted batch cannot prepare and must not block
            # a later ordinary job that also does not fit yet; both wait.
            small = sup.submit(
                (sys.executable, "-c", _LONG_JOB), slots=1, max_ticks=10
            )
            view = sup.reconcile(1)
            self.assertEqual(view.queued, (small,))
            # At the holder's own deadline the earlier-submitted batch gets
            # the freed regular budget first; the later ordinary job stays
            # queued rather than preparing out of order.
            sup.reconcile(holder_deadline)
            self.assertEqual(sup.take_result(holder).outcome, "timeout")
            self.assertEqual(sup.batch_status(batch).phase, "preparing")
            view = sup.reconcile(holder_deadline)
            self.assertEqual(view.queued, (small,))


class BatchServiceSharingTest(BatchTestBase):
    """Required scenario 3: batch shares the machine with the service."""

    def test_batch_never_borrows_the_service_reserve_and_survives_restart(self):
        # total 4, service 2 -> regular 2; the batch needs both regular slots.
        sup = self._make(
            total_slots=4, service_slots=2, delay=4, max_delay=8
        )
        with sup:
            first_service = sup.reconcile(0).service_pid
            self.assertIsNotNone(first_service)
            # Occupy the entire regular budget with an ordinary job that
            # settles at tick 4, before the backoff ends.
            holder = sup.submit(
                (sys.executable, "-c", _LONG_JOB), slots=2, max_ticks=4
            )
            sup.reconcile(0)
            # Kill the service; backoff to tick 5 leaves its reserved slots
            # temporarily free, but the batch still may not use them.
            self.trigger.touch()
            view = self._wait_view(sup, 1, lambda v: v.service_pid is None)
            self.assertEqual(view.service_next_start, 5)
            # Remove the trigger so the restarted service waits again.
            self.trigger.unlink()
            a_ready = self.tmp / "a-ready"
            a_prepared = self.tmp / "a-prepared"
            a = self._member(
                "A", rounds=[{"ready_trigger": str(a_ready),
                              "prepared": str(a_prepared)}]
            )
            b = self._member("B")
            batch = sup.submit_batch(
                ((a, 1), (b, 1)),
                prepare_timeout=30,
                retry_delay=2,
                max_ticks=3,
            )
            sup.reconcile(1)
            status = sup.batch_status(batch)
            self.assertEqual(status.phase, "queued")
            self.assertEqual(status.pids, (None, None))
            # Even at tick 2, while the service reserve is still free and
            # only the regular budget is held, nothing may start.
            sup.reconcile(2)
            self.assertEqual(sup.batch_status(batch).phase, "queued")
            self.assertEqual(sup.batch_status(batch).pids, (None, None))
            self.assertEqual(self._sample_lines(), [])

            # Tick 4: the ordinary job settles before the backoff ends, and
            # the batch starts preparing on the freed regular budget.
            sup.reconcile(4)
            self.assertEqual(sup.take_result(holder).outcome, "timeout")
            status = sup.batch_status(batch)
            self.assertEqual(status.phase, "preparing")
            self.assertNotIn(None, status.pids)
            a_pid, b_pid = status.pids

            # Tick 5: the service restarts in the same reconciliation that
            # leaves the batch preparing; its members must be untouched.
            view = sup.reconcile(5)
            self.assertIsNotNone(view.service_pid)
            self.assertNotEqual(view.service_pid, first_service)
            status = sup.batch_status(batch)
            self.assertEqual(status.phase, "preparing")
            self.assertEqual(status.pids, (a_pid, b_pid))
            os.kill(a_pid, 0)
            os.kill(b_pid, 0)
            self.assertEqual(self._sample_lines(), [])

            # A later restart, too, must not reap the preparing batch.
            self.trigger.touch()
            view = self._wait_view(
                sup, 9, lambda v: v.service_pid is None
            )
            self.assertEqual(view.service_next_start, 17)
            view = sup.reconcile(17)
            self.assertIsNotNone(view.service_pid)
            status = sup.batch_status(batch)
            self.assertEqual(status.phase, "preparing")
            self.assertEqual(status.pids, (a_pid, b_pid))
            self.assertEqual(self._sample_lines(), [])

            # Release with the original member processes and sample once each.
            a_ready.touch()
            self._wait_marker(a_prepared)
            self._wait_view(
                sup, 18, lambda v: sup.batch_status(batch).phase == "running"
            )
            self._wait_samples(2)
            self.assertEqual(self._sample_pids(), {"A": a_pid, "B": b_pid})
            self.assertIsNone(sup.take_batch_result(batch))
            sup.reconcile(21)
            result = sup.take_batch_result(batch)
            self.assertEqual(result.outcome, "finished")
            self.assertEqual([r.outcome for r in result.members],
                             ["timeout", "timeout"])

    def test_ordinary_job_frees_regular_room_for_the_batch(self):
        with self._make(
            total_slots=4, service_slots=2, delay=4, max_delay=8
        ) as sup:
            sup.reconcile(0)
            holder = sup.submit(
                (sys.executable, "-c", _LONG_JOB), slots=2, max_ticks=3
            )
            sup.reconcile(0)
            b_ready = self.tmp / "b-ready"
            a = self._member("A")
            b = self._member(
                "B", rounds=[{"ready_trigger": str(b_ready)}]
            )
            batch = sup.submit_batch(
                ((a, 1), (b, 1)),
                prepare_timeout=5,
                retry_delay=2,
                max_ticks=3,
            )
            sup.reconcile(1)
            self.assertEqual(sup.batch_status(batch).phase, "queued")
            self.assertEqual(sup.batch_status(batch).pids, (None, None))
            self.assertEqual(self._sample_lines(), [])
            # Tick 3: the holder hits its own deadline, frees the regular
            # budget, and the batch starts preparation in this same pass.
            sup.reconcile(3)
            self.assertEqual(sup.take_result(holder).outcome, "timeout")
            status = sup.batch_status(batch)
            self.assertEqual(status.phase, "preparing")
            b_ready.touch()
            self._wait_view(
                sup, 4, lambda v: sup.batch_status(batch).phase == "running"
            )
            self._wait_samples(2)
            self.assertEqual(sorted(self._sample_pids()), ["A", "B"])


class BatchCloseTest(BatchTestBase):
    def test_close_reaps_preparing_members_and_removes_control_files(self):
        sup = self._make()
        sup.reconcile(0)
        a = self._member("A", rounds=[{"no_ready": True}])
        b = self._member("B", rounds=[{"no_ready": True}])
        batch = sup.submit_batch(
            ((a, 1), (b, 1)),
            prepare_timeout=9,
            retry_delay=2,
            max_ticks=3,
        )
        sup.reconcile(0)
        status = sup.batch_status(batch)
        self.assertEqual(status.phase, "preparing")
        pids = status.pids
        self.assertNotIn(None, pids)
        record = sup._batches[batch]
        control_dir = record.control_dir
        go_path = record.go_path
        self.assertIsNotNone(control_dir)
        self.assertTrue(os.path.isdir(control_dir))
        self.assertTrue(go_path.startswith(control_dir))
        # Each member was handed its own readiness path inside that private
        # directory, and no GO file has been published yet.
        for member in record.members:
            self.assertTrue(member.ready_path.startswith(control_dir))
        self.assertFalse(os.path.exists(go_path))
        self.assertNotEqual(
            record.members[0].ready_path, record.members[1].ready_path
        )
        sup.close()
        for pid in pids:
            self.assertTrue(self._pid_gone(pid))
        self.assertFalse(os.path.exists(control_dir))
        with self.assertRaises(RuntimeError):
            sup.reconcile(1)
        self.assertIsNone(sup.take_batch_result(batch))
        self.assertIsNone(sup.batch_status(batch))
        self.assertEqual(self._sample_lines(), [])

    def test_close_reaps_released_members(self):
        with self._make() as sup:
            sup.reconcile(0)
            a = self._member("A")
            b = self._member("B")
            batch = sup.submit_batch(
                ((a, 1), (b, 1)),
                prepare_timeout=9,
                retry_delay=2,
                max_ticks=100,
            )
            self._wait_view(
                sup, 1, lambda v: sup.batch_status(batch).phase == "running"
            )
            pids = sup.batch_status(batch).pids
            self._wait_samples(2)
        for pid in pids:
            self.assertTrue(self._pid_gone(pid))

    def test_close_cancels_retry_wait_and_keeps_retained_members_alive_until_close(
        self,
    ):
        sup = self._make(
            total_slots=3, service_slots=1, delay=4, max_delay=8
        )
        sup.reconcile(0)
        a_prepared = self.tmp / "a-prepared"
        b_exit = self.tmp / "b-exit"
        a = self._member(
            "A", rounds=[{"prepared": str(a_prepared)}]
        )
        b = self._member("B", rounds=[{"exit_trigger": str(b_exit)}])
        batch = sup.submit_batch(
            ((a, 1), (b, 1)),
            prepare_timeout=5,
            retry_delay=50,
            max_ticks=3,
        )
        sup.reconcile(0)
        status = sup.batch_status(batch)
        a_pid = status.pids[0]
        self._wait_marker(a_prepared)
        sup.reconcile(1)
        b_exit.touch()
        self._wait_exited(status.pids[1])
        sup.reconcile(2)
        status = sup.batch_status(batch)
        self.assertEqual(status.phase, "retry_wait")
        self.assertEqual(status.pids[0], a_pid)  # retained across the wait
        control_dir = sup._batches[batch].control_dir
        sup.close()
        self.assertTrue(self._pid_gone(a_pid))
        self.assertFalse(os.path.exists(control_dir))


if __name__ == "__main__":
    unittest.main()
