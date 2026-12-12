"""Orchestrate historical issued-asset balance reconstruction."""

from balances import getAssetholderBalancesNow, updateAssetholderBalancesBasedOnTransfersAfterRecordDate
from horizon import HorizonClient
from ledger import getFirstBlockHeightAfterOrEqualToDate


def IssuedAsset(queryAsset, issuerAddress, desiredDateISO8601, *, client=None, rpc=None):
  """Return a provisional record-date balance mapping, not an audited snapshot."""
  client = client if client is not None else HorizonClient()
  root = client.root()
  runtimeSequenceNumber = int(root["history_latest_ledger"])
  ledgerClient = client
  ledgerRoot = root
  if rpc is not None:
    rpcRoot = rpc.root()
    if root.get("network_passphrase") != rpcRoot["network_passphrase"]:
      raise ValueError("Horizon and RPC must serve the same network")
    ledgerClient = rpc
    ledgerRoot = {
      "history_elder_ledger": max(int(root["history_elder_ledger"]), rpcRoot["history_elder_ledger"]),
      "history_latest_ledger": min(runtimeSequenceNumber, rpcRoot["history_latest_ledger"]),
    }
    if ledgerRoot["history_elder_ledger"] > ledgerRoot["history_latest_ledger"]:
      raise ValueError("Horizon and RPC have no overlapping ledger history")
  recordDateBlockHeight = getFirstBlockHeightAfterOrEqualToDate(
    desiredDateISO8601, client=ledgerClient, root=ledgerRoot
  )
  balances = getAssetholderBalancesNow(queryAsset, issuerAddress, client=client)
  return updateAssetholderBalancesBasedOnTransfersAfterRecordDate(
    queryAsset, issuerAddress, balances, runtimeSequenceNumber,
    recordDateBlockHeight, client=client
  )
