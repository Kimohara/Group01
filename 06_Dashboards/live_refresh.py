"""
live_refresh.py - keeps the dashboard up to date by itself.

    python 06_Dashboards\\live_refresh.py            (checks every 10 seconds; Ctrl+C to stop)
    python 06_Dashboards\\live_refresh.py 5          (every 5 seconds)

Every few seconds it re-reads the warehouse (same as build_dashboard.py). When something changed - an ETL
load, a deleted row, a restore, a backup - it rewrites data\\dw_data.js and data\\version.json, and the open
dashboard page reloads itself (it watches version.json; Live Server also reloads on the change).
Nothing is written while nothing changes. It waits while backup_restore.py is restoring, so a half-restored
database is never shown.
Keep it running in its own PowerShell window (venv active) during the demo.
"""
import os, sys, time
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from build_dashboard import build                                   # noqa: E402

LOCK = os.path.join(HERE, "..", "backups", ".restore_in_progress")
every = float(sys.argv[1]) if len(sys.argv) > 1 else 10.0
print(f"Live refresh every {every:g} s - Ctrl+C to stop. Open 06_Dashboards\\index.html (Live Server) and log in.")
while True:
    stamp = datetime.now().strftime("%H:%M:%S")
    try:
        if os.path.exists(LOCK):
            print(f"[{stamp}] restore in progress - waiting")
        elif build(quiet=True):
            print(f"[{stamp}] change detected -> dashboard updated (the page reloads by itself)")
    except KeyboardInterrupt:
        break
    except Exception as e:                                          # e.g. MySQL stopped, or a table is being rebuilt
        print(f"[{stamp}] skipped: {str(e)[:120]}")
    try:
        time.sleep(every)
    except KeyboardInterrupt:
        break
print("Live refresh stopped.")
