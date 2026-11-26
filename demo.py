from pathlib import Path
import sys
from tempfile import TemporaryDirectory

from supervisor import Supervisor


_CHILD = r"""
from pathlib import Path
import sys
p = Path(sys.argv[1])
p.write_text(p.read_text() + 'started\n' if p.exists() else 'started\n')
raise SystemExit(7)
"""


def run():
    with TemporaryDirectory() as tmp, Supervisor() as supervisor:
        marker = Path(tmp) / "starts"
        supervisor.target((sys.executable, "-c", _CHILD, str(marker)))
        supervisor.reconcile(0)
        assert supervisor.wait_child(5) == 7
        backoff = supervisor.reconcile(0)
        before = supervisor.reconcile(1)
        assert (before.phase, before.next_start) == ("backoff", 2)
        assert marker.read_text().splitlines() == ["started"]
        supervisor.reconcile(2)
        assert supervisor.wait_child(5) == 7
        starts = marker.read_text().splitlines()
        assert starts == ["started", "started"]
        supervisor.target(None)
        assert supervisor.reconcile(2).phase == "stopped"
        return backoff.last_exit, before.next_start, len(starts)


if __name__ == "__main__":
    status, deadline, starts = run()
    print(f"exit={status}; restart allowed at tick={deadline}; child runs={starts}")
