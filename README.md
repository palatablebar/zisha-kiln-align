> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# zisha_kiln_align

Deterministic micro-batch sharded feature reduction, linear-shrinkage gradient accumulation, warp drift gating, and transactional checkpoint ledger for Yixing Zisha clay kiln firing telemetry.

Built strictly on the Python 3.11 standard library with zero external runtime dependencies.

## Quickstart (Pure Python 3.11)

Run the full unit test suite directly from the repository root:

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

If `pytest` is installed in your local environment, you can also run:

```bash
PYTHONPATH=src pytest -q
# A root conftest.py also makes a bare `pytest -q` work from the repo root.
```

Run the built-in CLI workflows:

```bash
# Execute a deterministic multi-car firing cycle and rollback verification
PYTHONPATH=src python3 -m zisha_kiln_align demo

# Simulate power-loss restart, out-of-order chunks, padding supplements, and
# prove the resumed whole-kiln weights/digest match a one-shot reference
PYTHONPATH=src python3 -m zisha_kiln_align resume-demo --items 48 --chunks 4

# Run O(N) memory and throughput benchmark across micro-batches
PYTHONPATH=src python3 -m zisha_kiln_align bench --items 600 --batches 20

# Execute six-mode numerical parity and fault-replay audit
PYTHONPATH=src python3 -m zisha_kiln_align fault-replay

# Start the local HTTP API server
PYTHONPATH=src python3 -m zisha_kiln_align serve --host 127.0.0.1 --port 8000
```

## Architecture and Modules

The package `src/zisha_kiln_align/` is structured as seven physically isolated subpackages arranged in a strict acyclic dependency graph, plus top-level pipeline, HTTP, and CLI entrypoints:

| Subpackage | Responsibility |
| --- | --- |
| `kiln_car_intake` | Firing telemetry ingestion, causal cycle timestamp cutoff, padding and sensor-sentinel masking, canonical key sorting, and deterministic shard slicing. |
| `clay_shrink_scale` | Large-offset anchor-shifted feature centering and dispersion estimation for moisture, iron-oxide ratio, peak kiln temperature, and soak duration with zero-variance and empty-bucket guards. |
| `saggar_shard_fold` | Balanced pairwise high-precision `Decimal(prec=34)` binary-tree reduction over sorted canonical keys and exact late-car retraction deltas. |
| `firing_grad_step` | Micro-batch linear-shrinkage gradient staging, unified step reduction, L2 norm clipping, thermal-decay learning rate schedule, generation fencing, and atomic staged-gradient discard on rollback. |
| `warp_drift_gate` | Cross-batch warp residual evaluation, overflow-safe shifted exponent shard weighting, outlier kiln-car quarantine, and version-fenced gate policies. |
| `kiln_ckpt_ledger` | SQLite WAL checkpoint ledger (`kiln_generations`, `firing_commits`, `retracted_cars`, `cycle_state`, `cycle_chunks`, `cycle_samples`, `car_grouping_decisions`) with `BEGIN IMMEDIATE` optimistic generation concurrency, idempotent batch replay/conflict checks, crash-safe cycle fragment reassembly, retraction, and rollback. |
| `kiln_cycle_resume` | Crash-safe whole-kiln (整窑) fragment accumulation: canonical chunk fingerprints, persisted canonical samples, restart-safe reassembly, and single whole-cycle finalization. |
| `car_grouping_policy` | Deterministic mixed-car (`mixed_cars`, schedule-friendly) vs separate-car (`separate_cars`, crosstalk-isolating) trade-off scoring schedule pressure against residual/quarantine crosstalk risk; every verdict carries a stable reason code and a Chinese rationale persisted in the ledger audit trail. |
| `firing_parity_probe` | Six-mode parity verifier (single, micro, full, shuffled, sharded, padded), fault-replay harness (including restart/whole-kiln parity and canonical-receipt checks), and `tracemalloc` benchmark probe. |

Detailed design notes and contracts are documented in `docs/DESIGN.md` and `docs/SPEC.md`.

## HTTP API Endpoints

Start the HTTP service with `python3 -m zisha_kiln_align serve --host 127.0.0.1 --port 8000`. The service uses `ThreadingHTTPServer` with an explicit method and path dispatch table:

- `GET /healthz`: Liveness probe returning service identity and active ledger generation.
- `GET /routes`: Lists registered HTTP methods and endpoint paths.
- `POST /api/v1/kiln-batches`: Submits a kiln firing telemetry batch with `batch_key`, `expected_generation`, `cycle_cutoff_ts`, and `samples`. Returns `200` on commit or idempotent replay, `409` on generation or payload conflict. The receipt `payload_hash` is computed over the **screened canonical content** (canonical key, timestamps, scale-normalized Decimal values); `is_padding=true` empty saggar slots, out-of-range/blank slots, causal-expired readings, sentinels, and non-finite values never change the hash, training result, or receipt.
- `POST /api/v1/kiln-batches` (cycle-resume mode): add `cycle_key` (aliases `cycle_id`/`kiln_cycle_id`/`cycle_no`/`firing_cycle_id`, …) to accumulate fragments of one 整窑 across calls and process restarts; add `cycle_complete`/`is_final`/`last_batch` (or call the finalize endpoint) to book exactly one whole-kiln generation. Fragments are idempotent by canonical content hash and may arrive out of order. Optional `grouping` (`auto`/`mixed_cars`/`separate_cars`, aliases `混车`/`分车`) and schedule signals (`schedule_urgency`, `schedule_deadline_ts`, …) drive the car-grouping decision.
- `POST /api/v1/kiln-cycles/finalize` (alias `/api/v1/kiln-cycle/finalize`): Finalizes a buffered cycle into the single whole-kiln generation whose weights/digest match a one-shot submission regardless of chunk split, arrival order, or restart.
- `POST /api/v1/kiln-cycles/detail`: Returns one cycle's state, fragment audit rows, and grouping decisions.
- `GET /api/v1/kiln-cycles`: Lists all persisted cycles and their status.
- `POST /api/v1/car-grouping/decide`: Evaluates the mixed/separate policy from schedule and crosstalk signals and (when `cycle_key` is set) appends the verdict with its rationale to the ledger audit trail.
- `GET /api/v1/car-grouping/decisions`: Returns the append-only car-grouping decision audit (reason codes + human-readable reasons).
- `GET /api/v1/ledger/state`: Returns active ledger generation, epoch, rule version, model weights, scaler snapshot, recent commit history, cycles, and car-grouping decisions.
- `POST /api/v1/ledger/rollback`: Rolls back the ledger to `target_generation` while atomically resetting downstream scaler, gradient, and drift-gate state.
- `POST /api/v1/parity/check`: Runs the six-mode numerical parity check against supplied or synthetic kiln car samples.

### Whole-kiln resume and the mixed/separate trade-off

A kiln cycle (整窑) may be delivered as many 窑车 fragments over time, interrupted by a power outage, or switched between batches out of order. In cycle mode every fragment is screened by `kiln_car_intake`, fingerprinted on canonical accepted content, and persisted into `cycle_samples`/`cycle_chunks` inside the WAL ledger. A reopened `ZishaKilnPipeline(db_path=...)` reassembles the cycle from SQLite; finalization pins the cycle's base generation, recomputes the whole-cycle shift-invariant moments and canonical fold, and commits exactly one generation. Because the reduction is canonical and topology-invariant (the same guarantee behind six-mode parity), the booked weights, bias, MSE, and digest equal the one-shot whole-kiln run.

Before folding, `car_grouping_policy` scores **schedule pressure** (explicit urgency or deadline-vs-work math) against **crosstalk risk** (robust dispersion of per-car residuals, warp-gate quarantines, fleet size): high schedule pressure selects `mixed_cars` to protect the production plan; high divergence/quarantine with slack selects `separate_cars` to isolate cars; explicit caller modes always win. Every verdict is stored in `car_grouping_decisions` with a stable `reason_code` and a Chinese `rationale`, and is visible via `/api/v1/ledger/state`, `/api/v1/kiln-cycles/detail`, and `/api/v1/car-grouping/decisions` — the accounts always show why the trade-off was made.

## Configuration and Phase-2 Roadmap

Default numerical precision, gradient clipping limits, initial shrinkage weights, and warp drift thresholds live in `config/defaults.json`.

Planned Phase-2 extensions (intentionally scoped outside the current release):

1. Multi-mineral clay body embeddings (Zini, Zhuni, Duanni) layered onto the canonical feature vector without altering core shard reduction contracts.
2. Asynchronous multi-kiln ledger replication hooks for cross-plant checkpoint synchronization on top of the local SQLite WAL journal.
3. Piecewise thermal-curve spline residual modeling for non-linear vitrification regimes above 1220 C.

## Optional Container Deployment

To run the HTTP API inside a lightweight Python 3.11 container mapping host port `18570` to container port `8000`:

```bash
docker compose up -d --build
curl -s http://127.0.0.1:18570/healthz
docker compose down
```
