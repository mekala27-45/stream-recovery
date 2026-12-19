"""Private entry point for one disposable dispatcher process."""

from pathlib import Path
import sys

from ._store import dispatch


if __name__ == "__main__":
    directory, mode, target = sys.argv[1:]
    dispatch(Path(directory), mode, target)
