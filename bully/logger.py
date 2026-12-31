"""Thread-safe execution trace logger writing to console and log file."""

from datetime import datetime
from pathlib import Path
import threading
from typing import List, Optional


class TraceLogger:
    """Synchronized logger for Bully election traces.

    Outputs clean slide-compatible lines such as:
        [SYSTEM] Active Leader P5 terminated.
        [P2] Timeout detected! Initiating Election...
    while simultaneously archiving timestamped records to `logs/election_trace.log`.
    """

    def __init__(
        self,
        log_file: Optional[Path] = None,
        echo_console: bool = True,
        include_timestamps_on_console: bool = False,
        reset_file: bool = False,
    ) -> None:
        self._lock = threading.Lock()
        self._echo_console = echo_console
        self._include_timestamps_on_console = include_timestamps_on_console
        self._log_file = Path(log_file) if log_file is not None else None
        self._history: List[str] = []

        if self._log_file is not None:
            self._log_file.parent.mkdir(parents=True, exist_ok=True)
            if reset_file:
                self._log_file.write_text("", encoding="utf-8")

    def log(self, actor: str, message: str) -> str:
        """Emit a formatted trace line for an actor (e.g. 'P2' or 'SYSTEM')."""
        plain_line = f"[{actor}] {message}"
        ts = datetime.now().strftime("%H:%M:%S.%f")[:-3]
        file_line = f"{ts} {plain_line}"

        with self._lock:
            self._history.append(plain_line)
            if self._echo_console:
                if self._include_timestamps_on_console:
                    print(file_line, flush=True)
                else:
                    print(plain_line, flush=True)
            if self._log_file is not None:
                with self._log_file.open("a", encoding="utf-8") as fh:
                    fh.write(file_line + "\n")
        return plain_line

    def separator(self, title: str = "") -> None:
        """Write a visual section separator to console and log file."""
        line = f"=== {title} ===" if title else ("-" * 60)
        with self._lock:
            self._history.append(line)
            if self._echo_console:
                print(line, flush=True)
            if self._log_file is not None:
                with self._log_file.open("a", encoding="utf-8") as fh:
                    fh.write(line + "\n")

    @property
    def history(self) -> List[str]:
        """Return a snapshot copy of all logged plain lines."""
        with self._lock:
            return list(self._history)
