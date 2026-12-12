"""Stellar RPC transport and historical ledger metadata."""

from datetime import datetime, timezone
from hashlib import sha256
from itertools import count
from uuid import uuid4

import requests

from cache import LedgerCache


class RpcError(RuntimeError):
  """The RPC server returned an error or an invalid response."""


class RpcClient:
  def __init__(self, endpoint, *, networkPassphrase, cache=None,
               cacheNamespace=None, timeout=30, session=None):
    if not networkPassphrase:
      raise ValueError("An expected network passphrase is required")
    self.endpoint = endpoint
    self.networkPassphrase = networkPassphrase
    self.cache = cache if cache is not None else LedgerCache()
    if cacheNamespace is None:
      if self.cache.storage is not None:
        raise ValueError("Persistent RPC caching requires a cache namespace")
      cacheNamespace = uuid4().hex
    if not cacheNamespace:
      raise ValueError("Cache namespace must not be empty")
    # Hash the endpoint so provider credentials in URLs are not stored in SQLite.
    self.cacheScope = "rpc:" + sha256(
      repr((endpoint, networkPassphrase, cacheNamespace)).encode("utf-8")
    ).hexdigest()
    self.timeout = timeout
    self.session = session if session is not None else requests
    self.requestIds = count(1)
    self.networkVerified = False

  def call(self, method, params=None):
    requestId = next(self.requestIds)
    payload = {"jsonrpc": "2.0", "id": requestId, "method": method}
    if params is not None:
      payload["params"] = params
    response = self.session.post(self.endpoint, json=payload, timeout=self.timeout)
    response.raise_for_status()
    body = response.json()
    if (not isinstance(body, dict) or body.get("jsonrpc") != "2.0"
        or body.get("id") != requestId):
      raise RpcError(f"Invalid JSON-RPC response for {method}")
    if "error" in body:
      raise RpcError(f"{method} failed: {body['error']}")
    if not isinstance(body.get("result"), dict):
      raise RpcError(f"Missing or invalid result for {method}")
    return body["result"]

  def verifyNetwork(self):
    self.networkVerified = False
    actual = self.call("getNetwork").get("passphrase")
    if actual != self.networkPassphrase:
      raise RpcError("RPC network passphrase does not match the expected network")
    self.networkVerified = True

  def root(self):
    """Expose the common ledger-history interface used by ledger.py."""
    self.verifyNetwork()
    health = self.call("getHealth")
    if health.get("status") != "healthy":
      raise RpcError("RPC node is not healthy")
    oldest = int(health["oldestLedger"])
    latest = int(health["latestLedger"])
    if oldest < 1 or latest < oldest:
      raise RpcError("RPC has no usable ledger history")
    return {"history_elder_ledger": oldest, "history_latest_ledger": latest,
            "network_passphrase": self.networkPassphrase}

  def ledgerClosedAt(self, sequence):
    if not self.networkVerified:
      self.verifyNetwork()
    sequence = int(sequence)
    cached = self.cache.get(self.cacheScope, sequence)
    if cached is not None:
      return cached
    result = self.call("getLedgers", {
      "startLedger": sequence,
      "pagination": {"limit": 1},
    })
    ledgers = result.get("ledgers")
    if not isinstance(ledgers, list) or len(ledgers) != 1 or int(ledgers[0]["sequence"]) != sequence:
      raise RpcError("RPC returned an unexpected ledger sequence")
    closedAt = datetime.fromtimestamp(
      int(ledgers[0]["ledgerCloseTime"]), tz=timezone.utc
    ).isoformat().replace("+00:00", "Z")
    self.cache.put(self.cacheScope, sequence, closedAt)
    return closedAt
