"""
================================================================================
File Name        : watcher.py
Description      : Event-driven file watcher for the SCD2 Doctors pipeline.

                   Monitors the INCOMING_DIR folder in real-time and triggers
                   the SCD2 pipeline the moment a new CSV file lands. Uses
                   the `watchdog` library which leverages native OS filesystem
                   events (no polling):
                     - Windows: ReadDirectoryChangesW
                     - Linux:   inotify
                     - Mac:     FSEvents

                   Features:
                     - Detects both CREATE events (new file) and MOVE events
                       (some upload tools write to .tmp then rename).
                     - 2-second delay before processing — gives the OS time
                       to finish flushing the file to disk.
                     - Re-entry guard prevents two concurrent pipeline runs
                       if multiple files arrive within seconds.
                     - Picks up any file already in the folder at startup
                       (catch-up logic for missed events while watcher was off).

                   How to run:
                     python -m src.watcher

                   Keep this running in a terminal — or set it up as a
                   Windows service / systemd unit for 24/7 operation.

                   Press Ctrl+C to stop the watcher cleanly.
Project          : Oracle SCD2 Doctors Pipeline
Author           : Vishnu Sakthivel
Created Date     : 2026-05-26
Last Modified By : Vishnu Sakthivel
Last Modified On : 2026-06-04
Version          : 1.0.0
Team             : Data Engineering
Contact          : vishnusakthivel55@gmail.com
================================================================================
Change Log:
--------------------------------------------------------------------------------
Date         Author              Version    Description
--------------------------------------------------------------------------------
2026-05-26   Vishnu Sakthivel    1.0.0      Initial watchdog-based file
                                            watcher with create/move triggers
                                            and re-entry guard
2026-06-04   Vishnu Sakthivel    1.0.1      Added detailed inline comments
                                            and module header
================================================================================
"""

# ============================================================
# IMPORTS
# ============================================================
# Standard library
import time                                                # For sleep delays
import fnmatch                                              # For glob-style pattern matching
from pathlib import Path                                    # OS-independent paths

# Third-party
from watchdog.observers import Observer                     # Filesystem watcher engine
from watchdog.events import FileSystemEventHandler          # Base class for event handlers

# Project-internal
from src import config                                      # File paths, patterns
from src.pipeline import run                                # The pipeline runner to invoke
from src.logger import get_logger                           # Shared logger

# ============================================================
# LOGGER
# ============================================================
log = get_logger()


# ============================================================
# CLASS: CSV HANDLER
# ============================================================
class CSVHandler(FileSystemEventHandler):
    """
    Watchdog event handler that fires when files appear in INCOMING_DIR.

    Overrides two events from FileSystemEventHandler:
      - on_created : Triggered when a brand-new file is written.
      - on_moved   : Triggered when a file is renamed into the folder
                     (common with upload tools that use .tmp -> .csv).

    Both delegate to _trigger() which:
      1. Checks if the filename matches our pattern
      2. Waits 2 seconds for file write to settle
      3. Calls run() to execute the pipeline
      4. Guards against re-entry while a run is in progress
    """

    def __init__(self):
        # Initialize the parent class (required for watchdog handlers)
        super().__init__()

        # Re-entry guard: True while a pipeline run is in progress.
        # Prevents concurrent runs if multiple files arrive at once.
        # Set to True before run(), False in finally.
        self._processing = False

    # ----------------------------------------------------------------
    # Helper: does this filename match our pattern?
    # ----------------------------------------------------------------
    def _matches(self, path_str: str) -> bool:
        """
        Returns True if the given path matches FILE_PATTERN.

        Uses fnmatch (Unix shell-style globbing) so patterns like
        "doctors_*.csv" work the same as on the command line.
        """
        # Extract just the file name (drop the directory part)
        name = Path(path_str).name

        # Compare against the pattern (e.g. "doctors_*.csv")
        return fnmatch.fnmatch(name, config.FILE_PATTERN)

    # ----------------------------------------------------------------
    # Core trigger: filter, wait, run pipeline
    # ----------------------------------------------------------------
    def _trigger(self, path_str: str, event_type: str):
        """
        The main "do something when a file arrives" logic.

        Args:
            path_str   : Full path of the new file (from event).
            event_type : "CREATE" or "MOVE" (for logging).
        """

        # --------------------------------------------------------
        # Re-entry guard: skip if already processing another file
        # --------------------------------------------------------
        # Without this guard, dropping 3 files at once would spawn 3
        # overlapping pipeline runs all hitting the same DB tables.
        if self._processing:
            log.info("Pipeline busy, skipping event for %s", path_str)
            return

        # --------------------------------------------------------
        # Pattern filter: ignore files that don't match our pattern
        # --------------------------------------------------------
        # e.g. ignore .tmp files, hidden files, other formats.
        if not self._matches(path_str):
            return

        # --------------------------------------------------------
        # Wait briefly so the file is fully written before we read it
        # --------------------------------------------------------
        # Why? Because watchdog can fire on_created BEFORE the writing
        # program has finished flushing to disk. Reading too early
        # gives a truncated/partial file. 2 seconds is a safe default
        # for small CSVs; tune up if you handle very large files.
        log.info(
            "Detected %s: %s — waiting 2s for file to finish writing",
            event_type, path_str,
        )
        time.sleep(2)

        # --------------------------------------------------------
        # Run the pipeline (wrapped in try/finally so the re-entry
        # guard is always released, even if pipeline crashes).
        # --------------------------------------------------------
        self._processing = True
        try:
            # Call the main pipeline. It'll pick up the newest file
            # in the folder (which is the one we just got notified about).
            run()
        except Exception as e:
            # Pipeline crashes shouldn't crash the watcher.
            # Log and move on — the next file event can still trigger.
            log.exception("Pipeline crashed: %s", e)
        finally:
            # Always release the guard so future events can trigger
            self._processing = False

    # ----------------------------------------------------------------
    # Event hook: file was created
    # ----------------------------------------------------------------
    def on_created(self, event):
        """Fired by watchdog when a new file appears in the folder."""
        # Ignore directory creates — we only care about files
        if not event.is_directory:
            self._trigger(event.src_path, "CREATE")

    # ----------------------------------------------------------------
    # Event hook: file was moved/renamed into the folder
    # ----------------------------------------------------------------
    def on_moved(self, event):
        """
        Fired when a file is renamed/moved.

        Many upload tools (SFTP clients, etc.) write to a temporary
        name first (e.g. "doctors_X.csv.tmp"), then rename to the
        final name once writing is complete. We catch the final rename
        via on_moved using event.dest_path (the new name).
        """
        if not event.is_directory:
            # Use dest_path (the NEW name after rename), not src_path
            self._trigger(event.dest_path, "MOVE")


# ============================================================
# MAIN FUNCTION
# ============================================================
def main():
    """
    Start the watcher. Runs forever until Ctrl+C.
    """

    # Pretty banner to confirm the watcher is running
    log.info("=" * 60)
    log.info("File watcher starting")
    log.info("Watching folder : %s", config.INCOMING_DIR)
    log.info("File pattern    : %s", config.FILE_PATTERN)
    log.info("Press Ctrl+C to stop")
    log.info("=" * 60)

    # ----------------------------------------------------------------
    # CATCH-UP LOGIC: Process any file already in the folder at startup
    # ----------------------------------------------------------------
    # If the watcher was off and a file was dropped during that window,
    # we'd miss it (no event was fired while we weren't running).
    # So on startup, scan the folder once and process whatever's there.
    existing = list(config.INCOMING_DIR.glob(config.FILE_PATTERN))
    if existing:
        log.info("Found %d existing file(s) — processing now", len(existing))
        try:
            run()
        except Exception as e:
            log.exception("Startup run failed: %s", e)

    # ----------------------------------------------------------------
    # Set up the actual watcher
    # ----------------------------------------------------------------
    handler = CSVHandler()                  # Our custom event handler
    observer = Observer()                    # The watchdog engine

    # Tell observer: "watch this folder, send events to this handler".
    # recursive=False = don't watch subfolders (we only want top-level CSVs).
    observer.schedule(handler, str(config.INCOMING_DIR), recursive=False)

    # Start the background thread that listens to filesystem events
    observer.start()

    # ----------------------------------------------------------------
    # Keep the main thread alive — the observer runs in its own thread.
    # We just sleep in a loop until user presses Ctrl+C.
    # ----------------------------------------------------------------
    try:
        while True:
            # Sleep 1 second between checks — low CPU usage.
            # (The actual file event detection is done by the observer
            # thread, not this loop, so polling interval doesn't matter.)
            time.sleep(1)
    except KeyboardInterrupt:
        # User pressed Ctrl+C — start clean shutdown
        log.info("Stopping watcher...")
        observer.stop()

    # Wait for the observer thread to finish shutting down
    observer.join()
    log.info("Watcher stopped")


# ============================================================
# SCRIPT ENTRY POINT
# ============================================================
# Only runs when executed directly (python -m src.watcher),
# not when imported as a module.
if __name__ == "__main__":
    main()