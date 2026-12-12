import unittest
from unittest.mock import Mock

from IssuedAsset import IssuedAsset
from cache import LedgerCache
from ledger import getFirstBlockHeightAfterOrEqualToDate
from rpc import RpcClient, RpcError


PASSPHRASE = "Public Global Stellar Network ; September 2015"


def makeRpc(*results, cache=None, namespace=None):
  session = Mock()
  session.post.return_value.json.side_effect = [
    {"jsonrpc": "2.0", "id": index, "result": result}
    for index, result in enumerate(results, 1)
  ]
  return RpcClient("https://rpc.example", networkPassphrase=PASSPHRASE,
                   session=session, cache=cache, cacheNamespace=namespace), session


class RpcTests(unittest.TestCase):
  def testDateLookupAndCache(self):
    rpc, session = makeRpc(
      {"passphrase": PASSPHRASE},
      {"status": "healthy", "oldestLedger": 1, "latestLedger": 3},
      {"ledgers": [{"sequence": 1, "ledgerCloseTime": "1735689601"}]},
      {"ledgers": [{"sequence": 3, "ledgerCloseTime": "1735689603"}]},
      {"ledgers": [{"sequence": 2, "ledgerCloseTime": "1735689602"}]},
    )
    self.assertEqual(getFirstBlockHeightAfterOrEqualToDate(
      "2025-01-01T00:00:01.5Z", client=rpc), 2)
    self.assertEqual(rpc.ledgerClosedAt(2), "2025-01-01T00:00:02Z")
    self.assertEqual(session.post.call_count, 5)
    payload = session.post.call_args.kwargs["json"]
    self.assertEqual(payload["method"], "getLedgers")
    self.assertEqual(payload["params"], {"startLedger": 2, "pagination": {"limit": 1}})

  def testRejectWrongNetwork(self):
    rpc, session = makeRpc({"passphrase": "other"})
    with self.assertRaises(RpcError):
      rpc.root()
    self.assertEqual(session.post.call_count, 1)

  def testRejectWrongLedger(self):
    rpc, _ = makeRpc({"passphrase": PASSPHRASE},
                    {"ledgers": [{"sequence": 7, "ledgerCloseTime": "1735689607"}]})
    with self.assertRaises(RpcError):
      rpc.ledgerClosedAt(8)
    self.assertIsNone(rpc.cache.get(rpc.cacheScope, 8))

  def testRpcErrors(self):
    rpc, session = makeRpc()
    session.post.return_value.json.side_effect = None
    session.post.return_value.json.return_value = {
      "jsonrpc": "2.0", "id": 1, "error": {"code": -32602, "message": "invalid params"}
    }
    with self.assertRaises(RpcError):
      rpc.root()

  def testPersistentNamespaceRequired(self):
    with self.assertRaises(ValueError):
      makeRpc(cache=LedgerCache(storage=Mock()))

  def testNamespaceIsolation(self):
    cache = LedgerCache()
    first, _ = makeRpc(cache=cache, namespace="reset-1")
    second, _ = makeRpc(cache=cache, namespace="reset-2")
    self.assertNotEqual(first.cacheScope, second.cacheScope)

  def testHybridUsesRpcForDateOnly(self):
    horizon = Mock()
    horizon.root.return_value = {"network_passphrase": PASSPHRASE,
      "history_elder_ledger": 1, "history_latest_ledger": 4}
    horizon.records.side_effect = [
      [{"id": "holder", "balances": [
        {"asset_code": "USD", "asset_issuer": "issuer", "balance": "5"}
      ]}], [], [],
    ]
    rpc = Mock()
    rpc.root.return_value = {"network_passphrase": PASSPHRASE,
      "history_elder_ledger": 2, "history_latest_ledger": 3}
    rpc.ledgerClosedAt.side_effect = lambda seq: f"2025-01-01T00:00:0{seq}Z"
    self.assertEqual(IssuedAsset("USD", "issuer", "2025-01-01T00:00:03Z",
                                client=horizon, rpc=rpc), {"holder": 5.0})
    horizon.ledgerClosedAt.assert_not_called()
    self.assertEqual([call.args[0] for call in horizon.records.call_args_list],
      ["/accounts", "/ledgers/3/payments", "/ledgers/4/payments"])

  def testHybridRejectsNetworkMismatchAndMissingOverlap(self):
    horizon = Mock()
    horizon.root.return_value = {"network_passphrase": PASSPHRASE,
      "history_elder_ledger": 1, "history_latest_ledger": 4}
    rpc = Mock()
    rpc.root.return_value = {"network_passphrase": "other",
      "history_elder_ledger": 2, "history_latest_ledger": 3}
    with self.assertRaises(ValueError):
      IssuedAsset("USD", "issuer", "2025-01-01T00:00:03Z", client=horizon, rpc=rpc)
    rpc.root.return_value = {"network_passphrase": PASSPHRASE,
      "history_elder_ledger": 5, "history_latest_ledger": 6}
    with self.assertRaises(ValueError):
      IssuedAsset("USD", "issuer", "2025-01-01T00:00:03Z", client=horizon, rpc=rpc)
    horizon.records.assert_not_called()
