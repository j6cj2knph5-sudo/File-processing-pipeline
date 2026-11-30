"""Entry point: `python -m pipeline.worker`. SIGTERM or Ctrl-C ends after the current step."""

import signal
import threading
from types import FrameType

from pipeline.config import get_settings
from pipeline.worker.main import run_forever


def main() -> None:
    stop = threading.Event()

    def request_stop(_signum: int, _frame: FrameType | None) -> None:
        stop.set()

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    run_forever(get_settings(), stop)


if __name__ == "__main__":
    main()
