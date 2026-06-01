"""
File watcher — triggers the SCD2 pipeline the moment a new CSV lands
in INCOMING_DIR matching FILE_PATTERN.

Run with:
    python -m src.watcher

Keep this running in a terminal (or as a Windows service).
"""
import time
import fnmatch
from pathlib import Path
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler

from src import config
from src.pipeline import run
from src.logger import get_logger

log = get_logger()


class CSVHandler(FileSystemEventHandler):
    """Trigger the pipeline whenever a matching file is created or moved in."""

    def __init__(self):
        super().__init__()
        self._processing = False     # simple guard against re-entry

    def _matches(self, path_str: str) -> bool:
        name = Path(path_str).name
        return fnmatch.fnmatch(name, config.FILE_PATTERN)

    def _trigger(self, path_str: str, event_type: str):
        if self._processing:
            log.info("Pipeline busy, skipping event for %s", path_str)
            return
        if not self._matches(path_str):
            return

        log.info("Detected %s: %s — waiting 2s for file to finish writing",
                 event_type, path_str)
        # small delay so the file is fully written before we read it
        time.sleep(2)

        self._processing = True
        try:
            run()
        except Exception as e:
            log.exception("Pipeline crashed: %s", e)
        finally:
            self._processing = False

    def on_created(self, event):
        if not event.is_directory:
            self._trigger(event.src_path, "CREATE")

    def on_moved(self, event):
        # Some upload tools write to a temp name then rename
        if not event.is_directory:
            self._trigger(event.dest_path, "MOVE")


def main():
    log.info("=" * 60)
    log.info("File watcher starting")
    log.info("Watching folder : %s", config.INCOMING_DIR)
    log.info("File pattern    : %s", config.FILE_PATTERN)
    log.info("Press Ctrl+C to stop")
    log.info("=" * 60)

    # Process any file already sitting in the folder at startup
    existing = list(config.INCOMING_DIR.glob(config.FILE_PATTERN))
    if existing:
        log.info("Found %d existing file(s) — processing now", len(existing))
        try:
            run()
        except Exception as e:
            log.exception("Startup run failed: %s", e)

    handler = CSVHandler()
    observer = Observer()
    observer.schedule(handler, str(config.INCOMING_DIR), recursive=False)
    observer.start()

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        log.info("Stopping watcher...")
        observer.stop()
    observer.join()
    log.info("Watcher stopped")


if __name__ == "__main__":
    main()