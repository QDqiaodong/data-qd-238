"""A short walkthrough of HostSupervisor's backoff-gap borrowing.

The service owns 2 of 5 admission slots; diagnostics normally share the
other 3.  When the service exits and enters backoff, eligible diagnostics
may borrow its reserved slots, and an interruptible borrower is reclaimed
(most recent first) when the service is due to restart.

Run with:  python3 demo_host.py
"""

import sys
import tempfile
import time
from pathlib import Path

from supervisor import HostSupervisor

_SERVICE = r"""
import os
import sys
import time

while not os.path.exists(sys.argv[1]):
    time.sleep(0.02)
"""

_LONG = "import time; time.sleep(300)"


def run():
    with tempfile.TemporaryDirectory() as tmp:
        trigger = Path(tmp) / "trigger"
        sup = HostSupervisor(
            (sys.executable, "-c", _SERVICE, str(trigger)),
            total_slots=5,
            service_slots=2,
            delay=4,
            max_delay=8,
        )
        with sup:
            view = sup.reconcile(0)
            print("tick 0: service pid", view.service_pid)

            # The three regular slots are taken by a long-running diagnostic.
            normal = sup.submit(
                (sys.executable, "-c", _LONG), slots=3, max_ticks=100
            )
            sup.reconcile(0)

            # The service's unplanned exit (even code 0) starts a backoff to
            # tick 14, freeing its two reserved slots for borrowing.
            trigger.touch()
            view = sup.reconcile(10)
            while view.service_pid is not None:
                time.sleep(0.01)
                view = sup.reconcile(10)
            print(
                "tick 10: service down, restart allowed at",
                view.service_next_start,
                "last failure:",
                view.service_last_failure,
            )

            # Inadmissible: non-interruptible, would end after tick 14.
            too_long = sup.submit(
                (sys.executable, "-c", _LONG),
                slots=2,
                max_ticks=5,
            )
            # Admissible: finishes exactly at the restart tick.
            fits = sup.submit(
                (sys.executable, "-c", _LONG), slots=2, max_ticks=4
            )
            # Admissible and interruptible: no finish-by-restart requirement.
            interruptible = sup.submit(
                (sys.executable, "-c", _LONG),
                slots=2,
                max_ticks=10,
                interruptible=True,
            )
            view = sup.reconcile(10)
            print(
                "tick 10: running jobs",
                [j.job_id for j in view.running],
                "queued",
                view.queued,
            )

            # At tick 14 the short borrower times out on its own deadline;
            # the service restarts in the same reconciliation, never a tick
            # late.  Reclaimed borrowers would report "reclaimed" instead.
            view = sup.reconcile(14)
            print(
                "tick 14: service pid",
                view.service_pid,
                "running jobs",
                [j.job_id for j in view.running],
            )
            print("fits result:", sup.take_result(fits))
            print("normal still has no result:", sup.take_result(normal))
            _ = (too_long, interruptible)


if __name__ == "__main__":
    run()
