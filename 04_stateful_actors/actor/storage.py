# actor/storage.py
import asyncio
import sqlite3
import threading
from pathlib import Path

from shared import PersistedSessionState


class ActorStateStore:
    """Co-located SQLite WAL persistence layer for Stateful Actors.

    Mirrors the storage model of Cloudflare Durable Objects (embedded SQLite
    co-located with the actor runtime): reads and writes stay local to the node
    with sub-millisecond WAL commits, enabling fast rehydration after idle
    passivation or process restarts without external database round-trips.
    """

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        self._lock = threading.Lock()
        self._conn = self._open_connection(db_path)

    @staticmethod
    def _open_connection(db_path: str) -> sqlite3.Connection:
        if db_path != ":memory:":
            Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(db_path, check_same_thread=False)
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA busy_timeout=5000;")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS actor_sessions (
                session_id TEXT PRIMARY KEY,
                state_json TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
            """
        )
        conn.commit()
        return conn

    def _load_sync(self, session_id: str) -> PersistedSessionState | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT state_json FROM actor_sessions WHERE session_id = ?",
                (session_id,),
            ).fetchone()
        if row is None:
            return None
        return PersistedSessionState.model_validate_json(row[0])

    def _save_sync(self, state: PersistedSessionState) -> None:
        payload = state.model_dump_json()
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO actor_sessions (session_id, state_json, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(session_id) DO UPDATE SET
                    state_json = excluded.state_json,
                    updated_at = excluded.updated_at
                """,
                (state.session_id, payload, state.updated_at),
            )
            self._conn.commit()

    def _delete_sync(self, session_id: str) -> bool:
        with self._lock:
            cursor = self._conn.execute(
                "DELETE FROM actor_sessions WHERE session_id = ?",
                (session_id,),
            )
            self._conn.commit()
            return cursor.rowcount > 0

    def _list_all_sync(self) -> list[PersistedSessionState]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT state_json FROM actor_sessions ORDER BY updated_at DESC"
            ).fetchall()
        return [PersistedSessionState.model_validate_json(row[0]) for row in rows]

    async def load(self, session_id: str) -> PersistedSessionState | None:
        return await asyncio.to_thread(self._load_sync, session_id)

    async def save(self, state: PersistedSessionState) -> None:
        await asyncio.to_thread(self._save_sync, state)

    async def delete(self, session_id: str) -> bool:
        return await asyncio.to_thread(self._delete_sync, session_id)

    async def list_all(self) -> list[PersistedSessionState]:
        return await asyncio.to_thread(self._list_all_sync)

    def close(self) -> None:
        with self._lock:
            self._conn.close()
