"""A short walkthrough of HostSupervisor coordinated batch diagnostics.

A batch is two or more probes that must all be in place before the same
diagnosis round starts.  Each member receives its own
``SUPERVISOR_BATCH_READY`` path (create it when prepared) and one shared
``SUPERVISOR_BATCH_GO`` path (wait for it before sampling).  The supervisor
publishes GO only once every member is confirmed ready in the same
reconciliation; a failure in the first preparation round may be retried
exactly once.

Run with:  python3 demo_host_batch.py
"""

import json
import os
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

_MEMBER = r"""
import json
import os
import sys
import time

samples, tag, cfg = sys.argv[1], sys.argv[2], json.loads(sys.argv[3])
# Simulate a member whose configuration load is slow: it only becomes
# ready after a short delay.
time.sleep(cfg.get("prepare", 0))

with open(os.environ["SUPERVISOR_BATCH_READY"], "w"):
    pass

while not os.path.exists(os.environ["SUPERVISOR_BATCH_GO"]):
    time.sleep(0.005)

with open(samples, "a") as f:
    f.write("%s %d\n" % (tag, os.getpid()))
    f.flush()

time.sleep(300)
"""


def wait_for(sup, tick, predicate, timeout=10.0):
    deadline = time.monotonic() + timeout
    while True:
        view = sup.reconcile(tick)
        if predicate(view):
            return view
        if time.monotonic() > deadline:
            raise RuntimeError("condition never observed")
        time.sleep(0.01)


def run():
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        trigger = tmp / "trigger"
        samples = tmp / "samples"
        sup = HostSupervisor(
            (sys.executable, "-c", _SERVICE, str(trigger)),
            total_slots=5,
            service_slots=2,
        )
        with sup:
            sup.reconcile(0)

            def member(tag, prepare):
                return (
                    sys.executable,
                    "-c",
                    _MEMBER,
                    str(samples),
                    tag,
                    json.dumps({"prepare": prepare}),
                )

            batch = sup.submit_batch(
                ((member("producer", 0.05), 1),
                 (member("consumer", 0.15), 1)),
                prepare_timeout=5,
                retry_delay=2,
                max_ticks=4,
            )
            sup.reconcile(1)
            print("preparing:", sup.batch_status(batch))

            # Poll the same tick until the real processes have reached the
            # hands-off waiting state and the supervisor publishes GO.
            wait_for(
                sup, 1, lambda v: sup.batch_status(batch).phase == "running"
            )
            print("released:", sup.batch_status(batch))
            for _ in range(500):
                if samples.exists() and len(samples.read_text().splitlines()) == 2:
                    break
                time.sleep(0.01)
            print("samples:", samples.read_text().splitlines())

            sup.reconcile(5)
            result = sup.take_batch_result(batch)
            print("result:", result)


if __name__ == "__main__":
    run()
