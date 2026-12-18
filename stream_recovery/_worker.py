"""Disposable worker for one crash point. The parent checks the exit status."""

import json
import sys

from .ledger import consume


if __name__ == "__main__":
    path, mode, offset, point = sys.argv[1:]
    events = json.loads(sys.stdin.buffer.read())
    consume(path, events, mode, _target=(int(offset), point))
    raise SystemExit("worker missed the requested crash point")
