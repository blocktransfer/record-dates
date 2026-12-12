"""Collect current trustline balances and reverse supported payments."""

from horizon import HorizonClient


def getAssetholderBalancesNow(queryAsset, issuerAddress, *, client=None):
  client = client if client is not None else HorizonClient()
  balances = {}
  for account in client.records("/accounts", {"asset": f"{queryAsset}:{issuerAddress}", "limit": 200}):
    for balance in account["balances"]:
      if balance.get("asset_code") == queryAsset and balance.get("asset_issuer") == issuerAddress:
        balances[account["id"]] = float(balance["balance"])
        break
  return balances


def updateAssetholderBalancesBasedOnTransfersAfterRecordDate(
    queryAsset, issuerAddress, assetholderBalancesNow, runtimeSequenceNumber,
    recordDateBlockHeight, *, client=None):
  client = client if client is not None else HorizonClient()
  for sequence in range(recordDateBlockHeight, runtimeSequenceNumber + 1):
    for transfer in client.records(f"/ledgers/{sequence}/payments", {"limit": 200}):
      if (transfer["transaction_successful"] and transfer["type"] == "payment"
          and transfer.get("asset_issuer") == issuerAddress
          and transfer.get("asset_code") == queryAsset):
        sender = transfer["from"]
        recipient = transfer["to"]
        amount = float(transfer["amount"])
        assetholderBalancesNow[sender] = assetholderBalancesNow.get(sender, 0.0) + amount
        assetholderBalancesNow[recipient] = assetholderBalancesNow.get(recipient, 0.0) - amount
  return assetholderBalancesNow
