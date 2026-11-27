"""A short walkthrough of HostSupervisor's bounded report capture.

A diagnostic job may capture its stdout and stderr inside a host-wide byte
budget.  The supervisor drains both pipes on every reconcile so a verbose
diagnostic can never block; evidence that fits is delivered raw (bytes, per
stream), evidence past the limit is reported as "overflow", and discardable
evidence may be dropped to admit a newer job.

Run with:  python3 demo_host_reports.py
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


def wait_done(sup, tick, job_id):
    for _ in range(500):
        view = sup.reconcile(tick)
        if all(j.job_id != job_id for j in view.running):
            return view
        time.sleep(0.01)
    raise RuntimeError("job never finished")


def run():
    with tempfile.TemporaryDirectory() as tmp:
        trigger = Path(tmp) / "trigger"
        sup = HostSupervisor(
            (sys.executable, "-c", _SERVICE, str(trigger)),
            total_slots=5,
            service_slots=2,
            report_budget=256,
        )
        with sup:
            sup.reconcile(0)

            # 1. A complete report: both streams are returned as raw bytes.
            clean = sup.submit(
                (
                    sys.executable,
                    "-c",
                    "import sys\n"
                    "sys.stdout.buffer.write(b'stdout evidence\\n')\n"
                    "sys.stderr.buffer.write(b'stderr evidence\\n')",
                ),
                slots=1,
                max_ticks=10,
                report_limit=128,
            )
            wait_done(sup, 1, clean)
            print("complete:", sup.take_result(clean))

            # 2. Writing past the limit marks the whole report overflow; no
            #    truncated prefix is presented as complete evidence.
            over = sup.submit(
                (
                    sys.executable,
                    "-c",
                    "import sys; sys.stdout.write('x' * 300)",
                ),
                slots=1,
                max_ticks=10,
                report_limit=64,
            )
            wait_done(sup, 2, over)
            print("overflow:", sup.take_result(over))

            # 3. Discardable, unclaimed evidence can be dropped to make room
            #    for a newer capturing job; its process outcome is retained.
            old = sup.submit(
                (
                    sys.executable,
                    "-c",
                    "import sys; sys.stdout.write('a' * 192)",
                ),
                slots=1,
                max_ticks=10,
                report_limit=192,
                report_discardable=True,
            )
            wait_done(sup, 3, old)
            new = sup.submit(
                (sys.executable, "-c", "import time; time.sleep(300)"),
                slots=1,
                max_ticks=100,
                report_limit=128,
            )
            view = sup.reconcile(4)
            print("new job dispatched:", new in {j.job_id for j in view.running})
            print("old evidence now:", sup.take_result(old).report_state)
            sup.close()


if __name__ == "__main__":
    run()
