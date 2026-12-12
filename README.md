# Stellar Record Dates

Reconstruct the balances of holders of a Stellar issued asset at a historical record date using Stellar Horizon.

`StellarIssuedAsset.py` provides the existing issued-asset balance reconstruction implementation. It has known limitations, including concurrent balance changes and incomplete coverage of claimable balances and trades; it should not be treated as an authoritative record-date snapshot without reconciliation.
