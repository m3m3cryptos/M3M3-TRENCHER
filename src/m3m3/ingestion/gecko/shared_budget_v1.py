"""Campaign-wide public GeckoTerminal budget across the two collector processes."""
from __future__ import annotations

from contextlib import closing, contextmanager
from pathlib import Path
import sqlite3
import time


BUDGET_ENV = "M3M3_SHADOW_GECKO_BUDGET"
PUBLIC_REQUESTS_PER_MINUTE = 5
WINDOW_SECONDS = 60


class GeckoSharedBudgetV1:
    def __init__(self, path: str | Path, *, clock=time.time):
        self.path = Path(path)
        self.clock = clock

    @contextmanager
    def _transaction(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.path, timeout=0.25)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("CREATE TABLE IF NOT EXISTS starts (started_at REAL NOT NULL)")
            db.execute("CREATE TABLE IF NOT EXISTS cooldown (id INTEGER PRIMARY KEY, until REAL NOT NULL)")
            yield db

    def reserve(self) -> bool:
        """Reserve one HTTP attempt, or defer if the window or cooldown is full."""
        with self._transaction() as db:
            now = self.clock()
            db.execute("DELETE FROM starts WHERE started_at<=?", (now - WINDOW_SECONDS,))
            cooldown = db.execute("SELECT until FROM cooldown WHERE id=1").fetchone()
            if cooldown is not None and cooldown[0] > now:
                return False
            if db.execute("SELECT COUNT(*) FROM starts").fetchone()[0] >= PUBLIC_REQUESTS_PER_MINUTE:
                return False
            db.execute("INSERT INTO starts VALUES(?)", (now,))
            return True

    def pause(self, seconds: float = WINDOW_SECONDS) -> None:
        with self._transaction() as db:
            self._record_cooldown(db, self.clock() + max(WINDOW_SECONDS, seconds))

    def pause_until(self, deadline: float) -> None:
        """Restore an already timed cooldown without extending it on retry."""
        with self._transaction() as db:
            self._record_cooldown(db, deadline)

    @staticmethod
    def _record_cooldown(db, deadline):
        db.execute("""
            INSERT INTO cooldown VALUES(1, ?) ON CONFLICT(id) DO UPDATE
            SET until=MAX(cooldown.until, excluded.until)
            """, (deadline,))
