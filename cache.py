"""Bounded in-memory cache with an optional durable storage backend."""

from collections import OrderedDict


class LedgerCache:
  def __init__(self, storage=None, *, maxEntries=4096):
    if maxEntries < 0:
      raise ValueError("maxEntries must be nonnegative")
    self.storage = storage
    self.maxEntries = maxEntries
    self.entries = OrderedDict()

  def _remember(self, key, closedAt):
    if self.maxEntries:
      self.entries[key] = closedAt
      self.entries.move_to_end(key)
      while len(self.entries) > self.maxEntries:
        self.entries.popitem(last=False)

  def get(self, scope, sequence):
    key = (scope, sequence)
    if key in self.entries:
      self.entries.move_to_end(key)
      return self.entries[key]
    if self.storage is not None:
      closedAt = self.storage.get(scope, sequence)
      if closedAt is not None:
        self._remember(key, closedAt)
      return closedAt
    return None

  def put(self, scope, sequence, closedAt):
    if self.storage is not None:
      self.storage.put(scope, sequence, closedAt)
    self._remember((scope, sequence), closedAt)
