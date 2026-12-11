# Engineering Specification: zisha_kiln_align

## 1. Runtime and Dependency Constraints

- Runtime: Python 3.11+ standard library only (`sqlite3`, `decimal`, `dataclasses`, `hashlib`, `http.server`, `json`, `argparse`, `tracemalloc`, `unittest`, `math`, `time`, `random`, `pathlib`, `threading`).
- External packages: none (`dependencies = []` in `pyproject.toml`, comment-only `requirements.txt`).
- Default configuration path: `config/defaults.json`.

## 2. Canonical Data Schema

Each raw firing telemetry sample contains:

| Field | Type | Constraints |
| --- | --- | --- |
| `kiln_car_id` | `str` | Non-empty kiln car identifier (e.g. `car-01`). |
| `saggar_pos` | `int` | Non-negative saggar stack position (`>= 0`). |
| `sample_id` | `str` | Non-empty sample identifier unique within `(kiln_car_id, saggar_pos)`. |
| `event_ts` | `int` | Unix epoch seconds; rejected if `event_ts > cycle_cutoff_ts`. |
| `clay_moisture_pct` | `float \| str \| Decimal` | Finite numeric value, not equal to `-9999.0`. |
| `iron_oxide_ratio` | `float \| str \| Decimal` | Finite numeric value, not equal to `-9999.0`. |
| `peak_temp_c` | `float \| str \| Decimal` | Finite numeric value (supports large baseline offsets), not `-9999.0`. |
| `soak_hours` | `float \| str \| Decimal` | Finite numeric value, not equal to `-9999.0`. |
| `linear_shrinkage_pct` | `float \| str \| Decimal` | Measured vitrification linear shrinkage target, finite, not `-9999.0`. |
| `is_padding` | `bool` | Optional flag (`false` by default); `true` records are masked out. |

Canonical sort key: `(kiln_car_id, saggar_pos, sample_id)`.

## 3. Numerical Precision and Invariance Contract

- Internal accumulation precision: `Decimal` with `prec = 34`, `ROUND_HALF_EVEN`.
- Public scalar quantization: `Decimal("0.000000000001")` (`1e-12`).
- Parity requirement: Executing identical valid samples in `single`, `micro`, `full`, `shuffled`, `sharded`, and `padded` modes must yield identical `digest_hash`, `weights`, `bias`, `mean_mse`, and `warp_score`.
- Shift invariance: Adding a large constant offset (e.g. `1_000_000_000`) to `peak_temp_c` across all samples in a cycle must preserve normalized feature values and central standard deviation within `1e-12`.
- Edge guards: Empty buckets return unit standard deviations and zero means without division errors; zero-variance features normalize to `0`.

## 4. Concurrency, Idempotency, and Rollback Contract

- SQLite connection uses `PRAGMA journal_mode=WAL` and `BEGIN IMMEDIATE` write locks.
- Submitting an existing `batch_key` with an identical `payload_hash` returns `status = "idempotent_replay"` without incrementing `generation`.
- Submitting an existing `batch_key` with a different `payload_hash` fails with `IdempotencyPayloadConflictError` (HTTP `409`).
- Submitting a new `batch_key` with `expected_generation != active_generation` fails with `OptimisticGenerationConflictError` (HTTP `409`) and leaves in-memory module states unchanged.
- Rolling back to `target_generation` marks higher generations inactive, marks higher commits `rolled_back`, increments `epoch`, discards staged gradients, and re-synchronizes scaler and drift-gate versions.

## 5. CLI and HTTP Interface Specification

### CLI (`python3 -m zisha_kiln_align`)
- `demo`: Runs a multi-car cycle, verifies idempotent replay and rollback propagation, prints JSON summary.
- `bench [--items N] [--batches B]`: Measures throughput (`items/s`), P95 batch latency (`ms`), and `tracemalloc` peak memory (`KiB`).
- `fault-replay`: Runs six-mode parity, optimistic conflict, idempotency, late-car retraction, outlier quarantine, and rollback fencing; exits `0` only if `all_passed` is `true`.
- `serve [--host H] [--port P] [--db PATH]`: Launches `ThreadingHTTPServer`.

### HTTP Endpoints
- `GET /healthz`: `200 OK`
- `GET /routes`: `200 OK`
- `POST /api/v1/kiln-batches`: `200 OK`, `400 Bad Request`, or `409 Conflict`
- `GET /api/v1/ledger/state`: `200 OK`
- `POST /api/v1/ledger/rollback`: `200 OK`, `400 Bad Request`, `404 Not Found`, or `409 Conflict`
- `POST /api/v1/parity/check`: `200 OK` or `400 Bad Request`

## 6. Canonical Receipt Fingerprint Contract

The idempotency `payload_hash` of a kiln-batch receipt is the SHA-256 fingerprint
of the **screened canonical content**, never of the raw wire payload:

- Records masked by intake (`is_padding=true`, blank/non-empty car or sample id,
  negative or out-of-config saggar position, `event_ts > cycle_cutoff_ts`,
  non-finite values, `-9999.0` sentinels, duplicate canonical keys) are excluded.
- Each accepted row is rendered as
  `[kiln_car_id, saggar_pos, sample_id, event_ts, [4 canonical decimals], target, clay_batch_code]`
  in canonical key order; Decimals are canonicalized with `normalize()` +
  fixed-point formatting so numerically equal encodings (`15.0`, `15.00`,
  `"15"`) hash identically.
- The envelope is `{"cutoff": <cycle_cutoff_ts>, "rows": [...]}` with sorted
  JSON keys and compact separators.

Consequences: a supplementary transmission that only interleaves empty saggars or
expired readings with an already-booked `batch_key` yields the same
`payload_hash` and returns `status="idempotent_replay"` with the original
generation and stored result; genuinely different valid content still raises
`IdempotencyPayloadConflictError` (HTTP `409`). Masked records never enter
training, the fold digest, or the receipt.

## 7. Kiln-Cycle Resume and Whole-Kiln Parity Contract

A **kiln cycle (整窑)** groups all fragments of one firing cycle under a
`cycle_key` (HTTP/API aliases: `cycle_id`, `kiln_cycle_id`, `kiln_cycle_key`,
`cycle_no`, `firing_cycle_id`, …). The existing
`POST /api/v1/kiln-batches` / `ZishaKilnPipeline.submit_firing_cycle` interface
is reused; no separate ingestion protocol is introduced.

- Every fragment is screened and fingerprinted with the canonical fragment hash;
  fragments are persisted in `cycle_state`, `cycle_chunks`, and
  `cycle_samples` (SQLite WAL) inside write transactions. Fragment identity is
  the canonical content hash, so re-delivery after a power loss or with extra
  padding is an idempotent no-op; sample rows are deduplicated by
  `(cycle_key, canonical_key)` first-wins.
- A process restart opens the same file-backed ledger and reconstructs the cycle
  via `KilnCycleResumeService.load_samples`; no in-memory-only state is required.
- Finalization is triggered by `cycle_complete`/`is_final`/`last_batch` on a
  submission or by `POST /api/v1/kiln-cycles/finalize` /
  `ZishaKilnPipeline.finalize_cycle`. It pins the cycle `base_generation`,
  computes the whole-cycle scaler snapshot and canonical fold, stages all
  normalized samples under the pinned base model, and commits exactly one
  generation through `commit_cycle_finalization` (the cycle key is the
  `firing_commits` key). The booked weights, bias, `mean_mse`, and
  `digest_hash` MUST equal a one-shot submission over the union of valid samples,
  independent of chunk count, chunk order, arrival permutation, restart, padding
  density, or the chosen mixed/separate topology (the same topology-invariance
  guarantee as the six-mode parity probe).
- Re-finalization with identical whole-cycle content returns
  `idempotent_replay` at the original generation without advancing it; a new
  fragment after finalization or a conflicting whole-cycle hash raises a
  conflict (`409`). An unknown `cycle_key` finalize/detail raises
  `CycleNotFoundError` (HTTP `404`).

## 8. Car Grouping Decision and Audit Contract

The system chooses one of two processing topologies per cycle:

- `mixed_cars` (混车): all cars folded in one canonical reduction — minimal
  scheduling latency and the preferred path when schedule pressure is high or
  crosstalk risk is low.
- `separate_cars` (分车): per-kiln-car shards folded independently and merged —
  isolates cross-car crosstalk and supports exact per-car retraction; preferred
  when residual dispersion/quarantine risk is high and schedule slack exists.
- `auto`: deterministic rule in `CarGroupingPolicyService` driven by
  `schedule_pressure` (explicit `schedule_urgency`/`schedule_pressure`, or a
  deadline-vs-estimated-work calculation) and `crosstalk_risk` (weighted
  robust MAD dispersion of per-car mean residuals, warp-gate quarantine
  fraction/floor, and car count), with thresholds from
  `config/defaults.json["car_grouping"]`. Explicit modes always override.

Every decision records `chosen_mode`, a stable `reason_code`
(`mixed_schedule_pressure`, `mixed_low_crosstalk`,
`mixed_balanced_throughput`, `separate_crosstalk_risk`,
`separate_quarantine_isolation`, `explicit_mixed_override`,
`explicit_separate_override`), numeric scores/thresholds, and a Chinese
`rationale`. The authoritative cycle decision is inserted atomically with the
finalization commit into `car_grouping_decisions` and is queryable via
`GET /api/v1/car-grouping/decisions`, `POST /api/v1/kiln-cycles/detail`, and
`GET /api/v1/ledger/state` (`car_grouping_decisions`). A standalone
`POST /api/v1/car-grouping/decide` evaluates the policy and persists the audit
row when `cycle_key` is supplied.

## 9. Performance and Memory Constraints

- All reductions remain linear in valid sample count (canonical sort O(N log N)
  plus balanced pairwise Decimal trees O(N) arithmetic); cycle persistence uses
  per-chunk batched SQLite writes and never holds per-cycle raw payloads in the
  pipeline instance between requests.
- The shipped `bench` probe path is unchanged; increasing `--items` must keep
  throughput in the same O(N) regime and tracemalloc peak within the existing
  bounded envelope (the repository test caps `peak_memory_kib < 20480` for the
  default small run; scaling to tens of thousands of items stays in the single
  digits of MiB of traced Python allocations).

## 10. Deferred Phase-2 Capabilities

1. Multi-kiln federated checkpoint replication protocol.
2. Dynamic mineral-class schema migration tooling.
3. Streaming kiln-car thermocouple anomaly pre-filters.
