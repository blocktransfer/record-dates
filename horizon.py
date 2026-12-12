"""Horizon transport and pagination; no historical reconstruction logic."""

import requests

from cache import LedgerCache


class HorizonClient:
  def __init__(self, baseUrl="https://horizon.stellar.org", *, cache=None,
               cacheNamespace=None, timeout=30, session=None):
    self.baseUrl = baseUrl.rstrip("/")
    self.cache = cache if cache is not None else LedgerCache()
    if cacheNamespace is None:
      if self.baseUrl != "https://horizon.stellar.org" and self.cache.storage is not None:
        raise ValueError("Persistent caching on a custom endpoint requires a cache namespace")
      cacheNamespace = "public-mainnet" if self.baseUrl == "https://horizon.stellar.org" else "session"
    self.cacheScope = self.baseUrl + "|" + cacheNamespace
    self.timeout = timeout
    self.session = session if session is not None else requests

  def get(self, path, params=None):
    url = path if path.startswith(("https://", "http://")) else self.baseUrl + path
    response = self.session.get(url, params=params, timeout=self.timeout)
    response.raise_for_status()
    return response.json()

  def root(self):
    return self.get("/")

  def records(self, path, params=None):
    """Yield every record, following Horizon's pagination links."""
    page = self.get(path, params=params)
    seen = set()
    while page["_embedded"]["records"]:
      yield from page["_embedded"]["records"]
      nextUrl = page["_links"]["next"]["href"]
      if nextUrl in seen:
        raise RuntimeError("Horizon pagination repeated a cursor")
      seen.add(nextUrl)
      page = self.get(nextUrl)

  def ledgerClosedAt(self, sequence):
    sequence = int(sequence)
    cached = self.cache.get(self.cacheScope, sequence)
    if cached is not None:
      return cached
    ledger = self.get(f"/ledgers/{sequence}")
    if int(ledger["sequence"]) != sequence:
      raise ValueError("Horizon returned an unexpected ledger sequence")
    closedAt = ledger["closed_at"]
    self.cache.put(self.cacheScope, sequence, closedAt)
    return closedAt
