"""Orchestrate historical issued-asset balance reconstruction."""

from balances import getAssetholderBalancesNow, updateAssetholderBalancesBasedOnTransfersAfterRecordDate
from horizon import HorizonClient
from ledger import getFirstBlockHeightAfterOrEqualToDate


def IssuedAsset(queryAsset, issuerAddress, desiredDateISO8601, *, client=None):
  """Return a provisional record-date balance mapping, not an audited snapshot."""
  client = client if client is not None else HorizonClient()
  root = client.root()
  runtimeSequenceNumber = int(root["history_latest_ledger"])
  balances = getAssetholderBalancesNow(queryAsset, issuerAddress, client=client)
  recordDateBlockHeight = getFirstBlockHeightAfterOrEqualToDate(
    desiredDateISO8601, client=client, root=root
  )
  return updateAssetholderBalancesBasedOnTransfersAfterRecordDate(
    queryAsset, issuerAddress, balances, runtimeSequenceNumber,
    recordDateBlockHeight, client=client
  )
