# Isolated GOR PAPER RLC support candidate

This directory is reviewable source, not an accepted operational Core or a deployed service.

## Provenance and review
The first commit imports 100 selected source/test/config/schema files byte-for-byte from the reviewed original Core v15 export. The next commit changes seven existing modules and adds the instrument mapping, 22 targeted tests, and the isolated synthetic runner.

Original archive SHA256: 1a7ef74dc8b5aaa6cffec2c01f64ad3f8baaf58b5416c87be0448649de09cecd.
Historical export marker: 57f85a40b0cd5cb139273775105c65bf17a744ad.
authentic_git_head: null. File bytes/manifests establish identity; that historical marker is not a verified original Git HEAD.

SOURCE_IMPORT_MANIFEST.json lists all exact original/candidate file hashes and the excluded seven historical capture fixtures and 33 legacy runner scripts. The original package and baseline evidence remain linked from GOR #4/#5. The full old 309-case historical baseline is not claimed reproducible solely from this selected import.

## Resulting behavior
Only BTCUSDT and RLCUSDT spot PAPER instruments are allowlisted. Stream URL, frame symbol, initial REST snapshot request_url, normalized instrument, storage identity and profile/request binding are checked. RLC snapshots missing or contradicting their request_url fail closed. Legacy BTC packet bytes remain compatible.

The expanded path is diff-depth WebSocket plus REST snapshot bootstrap -> stream normalization -> verifier -> paper -> ledger/replay. The standalone legacy REST normalization module retains BTC-only scope.

## Tests and boundaries
Actual final candidate checks: 285 offline pytest PASS (263 existing +22 new), four BTC PostgreSQL stream-storage tests PASS, and 19 separate synthetic RLC PostgreSQL acceptance checks PASS. The latter published one virtual order/fill with a balanced ledger and exact persisted replay; no market call or real order was made. The old capture-fixture PostgreSQL test was explicitly deselected.

An independent agent context personally reran the 22 targeted tests with network/worker blocking and reviewed the final bytes. This is not a different model platform or human Core acceptance.

The PG runner scripts/check_rlc_acceptance.py intentionally enforces the existing private-VPS path, non-root process, isolated socket/DB name and GOR_SIMULATION_LIVE=0 safeguards. It temporarily writes only a disposable source copy's config and restores it. It is not a generic CLI or a production job. The caller must create/clean its own isolated PostgreSQL cluster and provide the existing dependencies; do not point it at a production database.

Pinned virtual capital, fees and USDT/USD FX remain explicit simulation assumptions. Exchange LOT_SIZE/MIN_NOTIONAL validity, actual future market fills, live-capture behavior and trading performance are not proven. The old RLC candidate remains DISCOVERY_ONLY; this new synthetic request is not an autonomous discovered signal. Human GitHub approval, merge, deployment and a new public capture remain separate future steps under #9.
