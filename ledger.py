"""Resolve a record-date timestamp against the available ledger history."""

from dateutil.parser import isoparse

from horizon import HorizonClient


def getFirstBlockHeightAfterOrEqualToDate(desiredDateISO8601, *, client=None, root=None):
  client = client if client is not None else HorizonClient()
  root = root if root is not None else client.root()
  desired = isoparse(desiredDateISO8601)
  if desired.tzinfo is None:
    raise ValueError("Record date must include a timezone")
  low = int(root["history_elder_ledger"])
  high = int(root["history_latest_ledger"])
  if low < 1 or high < low:
    raise ValueError("Horizon has no usable ledger history")
  if desired < isoparse(client.ledgerClosedAt(low)):
    raise ValueError("Record date predates available Horizon history")
  if desired > isoparse(client.ledgerClosedAt(high)):
    raise ValueError("Record date is later than the latest indexed ledger")
  while low < high:
    middle = (low + high) // 2
    if isoparse(client.ledgerClosedAt(middle)) < desired:
      low = middle + 1
    else:
      high = middle
  return low
