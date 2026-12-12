# Stellar Record Dates

Reconstruct the balances of holders of a Stellar issued asset at a historical record date using Stellar Horizon, with optional Stellar RPC ledger lookup.

## Modules

- `IssuedAsset.py`: public entry point and reconstruction orchestration.
- `horizon.py`: HTTP requests, pagination, and ledger metadata retrieval.
- `rpc.py`: JSON-RPC transport, network validation, retention discovery, and cached ledger timestamps.
- `ledger.py`: resolve the first ledger closed at or after the requested timestamp.
- `balances.py`: current trustline balances and reversal of supported payments.
- `cache.py`: bounded in-memory ledger metadata cache with an optional storage backend.
- `storage.py`: persistent SQLite implementation of the cache's `get(scope, sequence)` and `put(scope, sequence, closedAt)` interface.

## Usage

Install the dependencies with `python -m pip install -r requirements.txt`. The original three-argument `IssuedAsset` call remains available. To reuse ledger metadata across invocations, pass a configured Horizon client:

```python
from IssuedAsset import IssuedAsset
from cache import LedgerCache
from horizon import HorizonClient
from storage import SQLiteLedgerStorage

client = HorizonClient(cache=LedgerCache(SQLiteLedgerStorage("ledger-cache.sqlite3")))
balances = IssuedAsset(assetCode, issuerAddress, recordDateISO8601, client=client)
```

Only closed-ledger timestamps are cached; current account balances, the Horizon root, and payment pages are always fetched afresh. Cache keys include the endpoint and namespace. For a custom endpoint with durable storage, supply an explicit `cacheNamespace` and change it after a network reset or endpoint network change. The SQLite file is a disposable acceleration layer, not an authoritative ledger archive or shareholder register.

## RPC support

Use an RPC provider on the same network as your Horizon provider:

```python
from rpc import RpcClient

rpc = RpcClient(
  rpcEndpoint,
  networkPassphrase="Public Global Stellar Network ; September 2015",
  cache=LedgerCache(SQLiteLedgerStorage("ledger-cache.sqlite3")),
  cacheNamespace="mainnet",
)
balances = IssuedAsset(assetCode, issuerAddress, recordDateISO8601, client=client, rpc=rpc)
```

The RPC client checks `getNetwork` and `getHealth`, then uses `getLedgers` for the date search. The requested date must fall within the overlapping retained history of both providers; RPC errors are surfaced rather than silently switching sources. The Horizon provider's latest indexed ledger remains the upper bound for reversing payments. To look up a ledger using RPC alone, call `getFirstBlockHeightAfterOrEqualToDate(recordDateISO8601, client=rpc)` from `ledger.py`.

RPC caches closed-ledger timestamps using a separate endpoint/network/namespace key. Durable RPC caching requires an explicit namespace; change it after a reset. RPC does not provide Horizon's asset-holder listing, and this implementation does not yet decode ledger-close XDR to reconstruct a complete trustline snapshot from RPC alone. Horizon is still required for holder enumeration and payment reversal.

## Limitations

Concurrent balance changes can still make the account collection inconsistent with the initial ledger height. Claimable balances, trades, path payments, and other balance-changing operations are not fully reconstructed. The calculation retains the original floating-point representation and inclusive reversal boundary (the first ledger closed at or after the requested date). Horizon retention constrains available dates. Do not use the result as an authoritative record-date snapshot without reconciliation.

Run the offline tests with `python -m unittest discover -s tests`.
