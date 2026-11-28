# Isolated GOR PAPER RLC support

This directory contains the RLC support merged through [PR #11](https://github.com/euintelhub-lang/GOR-V3/pull/11), not an accepted operational Core or a deployed service.

## Documented status

Last documentation check: 2026-11-28T11:32:41+02:00 (2026-11-28T09:32:41.851Z), against [source commit `b2457aa8fde02b4ff5f9cadacdf3256335efd788`](https://github.com/euintelhub-lang/GOR-V3/commit/b2457aa8fde02b4ff5f9cadacdf3256335efd788) and the current records in [#9](https://github.com/euintelhub-lang/GOR-V3/issues/9). The bounded executions below took place on 2026-11-27; this documentation check is not a new runtime or market-data probe.

Rumen explicitly approved PR #11 head `7060609edf6e6df61000937b5e9aaf1e2df37483`; the recorded GitHub review and merge are documented in #9. Merge commit: `b2457aa8fde02b4ff5f9cadacdf3256335efd788`. Human approval, merge, deployment and operational acceptance are separate facts.

One new bounded public-data probe captured a decision input (eight original WebSocket frames and one REST snapshot, with four applied updates). The persisted verification passed with `SPOT_ENTRY_GATES_PASS`, and its verification output was replayed exactly. The subsequent capture needed for virtual execution ended with two reported `TimeoutError` sessions and no valid execution input. The underlying cause remains unknown.

Within that public-data probe, PAPER execution did not start: the isolated test database contained one raw event, one verification, zero paper orders, zero paper fills and zero ledger entries. This is `PAPER NOT_RUN`, not a terminal `NO_FILL`, and these counts do not describe the project's full history or a real exchange account. A complete public-input paper/ledger replay and continuous capture reliability remain unproven.

The request was supplied by the test caller, not discovered autonomously. Fees and USDT/USD FX remain explicit simulation assumptions. The old scanner RLC candidate remains `DISCOVERY_ONLY`. Detailed provenance, timestamps, hashes and the blocked execution stage remain in #9.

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
Checks of the final support candidate before merge (these results apply to that tested version and those conditions): 285 offline pytest PASS (263 existing +22 new), four BTC PostgreSQL stream-storage tests PASS, and 19 separate synthetic RLC PostgreSQL acceptance checks PASS. The latter published one virtual order/fill with a balanced ledger and exact persisted replay; no market call or real order was made. The old capture-fixture PostgreSQL test was explicitly deselected.

An independent agent context personally reran the 22 targeted tests with network/worker blocking and reviewed the final bytes. This is not a different model platform or human Core acceptance.

The PG runner scripts/check_rlc_acceptance.py intentionally enforces the existing private-VPS path, non-root process, isolated socket/DB name and GOR_SIMULATION_LIVE=0 safeguards. It temporarily writes only a disposable source copy's config and restores it. It is not a generic CLI or a production job. The caller must create/clean its own isolated PostgreSQL cluster and provide the existing dependencies; do not point it at a production database.

Pinned virtual capital, fees and USDT/USD FX remain explicit simulation assumptions. Exchange LOT_SIZE/MIN_NOTIONAL validity, actual future market fills, continuous capture reliability and trading performance are not proven. The historical synthetic checks above do not establish the completion of the later public-input PAPER chain. Deployment as a service and final operational Core acceptance are not established; consult #9 for the current engineering state.
