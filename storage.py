"""Durable ledger metadata storage using the Python standard library."""

import sqlite3
from contextlib import closing


class SQLiteLedgerStorage:
  def __init__(self, path):
    self.path = str(path)
    if not self.path or self.path == ":memory:":
      raise ValueError("Use a filesystem path for durable storage")
    with closing(sqlite3.connect(self.path)) as connection, connection:
      connection.execute("""
        CREATE TABLE IF NOT EXISTS ledger_close_times (
          scope TEXT NOT NULL,
          sequence INTEGER NOT NULL,
          closed_at TEXT NOT NULL,
          PRIMARY KEY (scope, sequence)
        )
      """)

  def get(self, scope, sequence):
    with closing(sqlite3.connect(self.path)) as connection:
      row = connection.execute(
        "SELECT closed_at FROM ledger_close_times WHERE scope = ? AND sequence = ?",
        (scope, sequence),
      ).fetchone()
    return row[0] if row is not None else None

  def put(self, scope, sequence, closedAt):
    with closing(sqlite3.connect(self.path)) as connection, connection:
      connection.execute(
        "INSERT INTO ledger_close_times (scope, sequence, closed_at) VALUES (?, ?, ?) "
        "ON CONFLICT (scope, sequence) DO NOTHING",
        (scope, sequence, closedAt),
      )
      row = connection.execute(
        "SELECT closed_at FROM ledger_close_times WHERE scope = ? AND sequence = ?",
        (scope, sequence),
      ).fetchone()
      if row[0] != closedAt:
        raise ValueError("Conflicting ledger metadata; check the cache namespace")
