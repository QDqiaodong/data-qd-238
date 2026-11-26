import subprocess
import sys
from unittest import TestCase

from demo import run
from supervisor import Supervisor


class SupervisorTest(TestCase):
    def test_real_exits_drive_restart(self):
        self.assertEqual(run(), (7, 2, 2))

    def test_capped_backoff_and_spec_change_resets(self):
        one = (sys.executable, "-c", "raise SystemExit(4)")
        two = (sys.executable, "-c", "raise SystemExit(5)")
        with Supervisor(delay=2, max_delay=3) as service:
            service.target(one)
            for tick, delay in ((0, 2), (2, 3), (5, 3)):
                self.assertEqual(service.reconcile(tick).phase, "running")
                self.assertEqual(service.wait_child(5), 4)
                self.assertEqual(service.reconcile(tick).next_start, tick + delay)
            service.target(two)
            self.assertEqual(service.reconcile(5).phase, "running")
            self.assertEqual(service.wait_child(5), 5)
            self.assertEqual(service.reconcile(5).next_start, 7)

    def test_stop_cancels_future_retry(self):
        with Supervisor() as service:
            service.target((sys.executable, "-c", "pass"))
            service.reconcile(10)
            self.assertEqual(service.wait_child(5), 0)
            self.assertEqual(service.reconcile(11).phase, "backoff")
            service.target(None)
            self.assertEqual(service.reconcile(12).phase, "stopped")
            self.assertEqual(service.reconcile(99).phase, "stopped")
            with self.assertRaises(ValueError):
                service.reconcile(98)
            with self.assertRaises(RuntimeError):
                service.wait_child(0)

    def test_stop_reaps_running_child_without_waiting_for_natural_exit(self):
        with Supervisor() as service:
            service.target((sys.executable, "-c", "import time; time.sleep(60)"))
            first = service.reconcile(0)
            with self.assertRaises(subprocess.TimeoutExpired):
                service.wait_child(0)
            self.assertEqual(service.reconcile(0).pid, first.pid)
            service.target(None)
            self.assertEqual(service.reconcile(1).phase, "stopped")
