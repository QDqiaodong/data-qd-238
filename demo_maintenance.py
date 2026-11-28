"""A short walkthrough of offline-maintenance coordination.

Run with:  python3 demo_maintenance.py

A real payload keeps reading/writing ``root/data``.  An operator registers a
maintenance round, the controller stops and reaps its own payload, and only
then may a repair process enter the single offline window, replace the whole
data directory and finish.  The next reconcile starts a fresh payload that
reads the repaired data.
"""

import os
import shutil
import sys
import tempfile
import time
from pathlib import Path

from supervisor import Supervisor, maintenance_window, request_maintenance

_PAYLOAD = r"""
import os
import sys
import time

data, stop = sys.argv[1], sys.argv[2]
os.makedirs(data, exist_ok=True)
with open(os.path.join(data, "runs.txt"), "a") as handle:
    handle.write("run %d\n" % os.getpid())
while not os.path.exists(stop):
    time.sleep(0.01)
"""


def _wait(predicate, timeout=10.0):
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise SystemExit("timed out")
        time.sleep(0.01)


def run():
    with tempfile.TemporaryDirectory() as tmp:
        root = os.path.join(tmp, "root")
        os.mkdir(root)
        data = Path(tmp) / "data"
        stop = Path(tmp) / "stop"
        argv = (sys.executable, "-c", _PAYLOAD, str(data), str(stop))

        with Supervisor(maintenance_root=root) as sup:
            sup.target(argv)
            first = sup.reconcile(0)
            _wait(lambda: (data / "runs.txt").exists())
            (data / "value.txt").write_text("old")

            ticket = request_maintenance(root)
            view = sup.reconcile(0)
            print("after request:", view.phase, "pid:", view.pid)
            _wait(lambda: not os.path.exists("/proc/%d" % first.pid))

            with maintenance_window(root, ticket) as window:
                shutil.rmtree(data)
                os.mkdir(data)
                (data / "value.txt").write_text("new")
                window.complete()

            restarted = sup.reconcile(0)
            _wait(lambda: (data / "runs.txt").exists())
            stop.touch()
            print("restarted phase:", restarted.phase)
            print("payload read:", (data / "value.txt").read_text())
            return restarted.phase, (data / "value.txt").read_text()


if __name__ == "__main__":
    phase, value = run()
    print(f"phase={phase}; payload read {value!r}")
