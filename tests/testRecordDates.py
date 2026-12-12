import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock

from IssuedAsset import IssuedAsset
from balances import getAssetholderBalancesNow, updateAssetholderBalancesBasedOnTransfersAfterRecordDate
from cache import LedgerCache
from horizon import HorizonClient
from ledger import getFirstBlockHeightAfterOrEqualToDate
from storage import SQLiteLedgerStorage


class CacheTests(unittest.TestCase):
  def testPersistentCacheAndNamespaceIsolation(self):
    with tempfile.TemporaryDirectory() as directory:
      path = Path(directory) / "cache.sqlite3"
      first = LedgerCache(SQLiteLedgerStorage(path))
      first.put("mainnet", 9, "2025-01-01T00:00:00Z")
      second = LedgerCache(SQLiteLedgerStorage(path))
      self.assertEqual(second.get("mainnet", 9), "2025-01-01T00:00:00Z")
      self.assertIsNone(second.get("other", 9))
      with self.assertRaises(ValueError):
        second.put("mainnet", 9, "2025-01-02T00:00:00Z")

  def testMemoryEviction(self):
    cache = LedgerCache(maxEntries=1)
    cache.put("mainnet", 1, "first")
    cache.put("mainnet", 2, "second")
    self.assertIsNone(cache.get("mainnet", 1))
    self.assertEqual(cache.get("mainnet", 2), "second")

  def testOnlyLedgerMetadataCached(self):
    session = Mock()
    session.get.return_value.json.return_value = {"sequence": 9, "closed_at": "2025-01-01T00:00:00Z"}
    client = HorizonClient(session=session)
    self.assertEqual(client.ledgerClosedAt(9), client.ledgerClosedAt(9))
    self.assertEqual(session.get.call_count, 1)
    client.root()
    client.root()
    self.assertEqual(session.get.call_count, 3)


class ReconstructionTests(unittest.TestCase):
  def testDateLookup(self):
    client = Mock()
    root = {"history_elder_ledger": 1, "history_latest_ledger": 4}
    client.ledgerClosedAt.side_effect = lambda seq: f"2025-01-01T00:00:0{seq}Z"
    self.assertEqual(getFirstBlockHeightAfterOrEqualToDate(
      "2025-01-01T00:00:02.5Z", client=client, root=root), 3)
    self.assertEqual(getFirstBlockHeightAfterOrEqualToDate(
      "2025-01-01T00:00:04Z", client=client, root=root), 4)
    for date in ("2025-01-01T00:00:00Z", "2025-01-01T00:00:05Z"):
      with self.assertRaises(ValueError):
        getFirstBlockHeightAfterOrEqualToDate(date, client=client, root=root)

  def testExactIssuer(self):
    client = Mock()
    client.records.return_value = [{"id": "holder", "balances": [
      {"asset_code": "USD", "asset_issuer": "other", "balance": "100"},
      {"asset_code": "USD", "asset_issuer": "issuer", "balance": "7"},
    ]}]
    self.assertEqual(getAssetholderBalancesNow("USD", "issuer", client=client), {"holder": 7.0})

  def testEmptyLedgerAndMissingSender(self):
    client = Mock()
    payment = {"transaction_successful": True, "type": "payment",
      "asset_issuer": "issuer", "asset_code": "USD", "from": "sender",
      "to": "recipient", "amount": "2"}
    client.records.side_effect = [[], [payment], []]
    self.assertEqual(updateAssetholderBalancesBasedOnTransfersAfterRecordDate(
      "USD", "issuer", {"recipient": 5}, 3, 1, client=client),
      {"sender": 2.0, "recipient": 3.0})
    self.assertEqual([call.args[0] for call in client.records.call_args_list],
      ["/ledgers/1/payments", "/ledgers/2/payments", "/ledgers/3/payments"])

  def testPagination(self):
    session = Mock()
    session.get.return_value.json.side_effect = [
      {"_embedded": {"records": [1]}, "_links": {"next": {"href": "https://horizon.stellar.org/page2"}}},
      {"_embedded": {"records": [2]}, "_links": {"next": {"href": "https://horizon.stellar.org/page3"}}},
      {"_embedded": {"records": []}},
    ]
    self.assertEqual(list(HorizonClient(session=session).records("/accounts")), [1, 2])

  def testPublicEntryPoint(self):
    client = Mock()
    client.root.return_value = {"history_elder_ledger": 1, "history_latest_ledger": 2}
    client.ledgerClosedAt.side_effect = lambda seq: f"2025-01-01T00:00:0{seq}Z"
    client.records.side_effect = [[{"id": "holder", "balances": [
      {"asset_code": "USD", "asset_issuer": "issuer", "balance": "5"}]}], []]
    self.assertEqual(IssuedAsset("USD", "issuer", "2025-01-01T00:00:02Z", client=client), {"holder": 5.0})
