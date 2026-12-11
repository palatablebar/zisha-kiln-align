"""SQLite WAL checkpoint ledger with BEGIN IMMEDIATE optimistic concurrency."""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from contextlib import contextmanager
from decimal import Decimal
from pathlib import Path
from typing import Iterator, Sequence

from .contracts import (
    CommitReceipt,
    CycleChunkAck,
    CycleChunkRecord,
    CycleNotFoundError,
    CycleSampleRecord,
    CycleStateRecord,
    GroupingDecisionRecord,
    IdempotencyPayloadConflictError,
    LedgerGenerationRecord,
    LedgerNotFoundError,
    LedgerStateView,
    OptimisticGenerationConflictError,
    RetractionEntry,
    RollbackRecord,
)

_SCHEMA_SQL = (
    "CREATE TABLE IF NOT EXISTS kiln_generations (generation INTEGER PRIMARY KEY, rule_version TEXT NOT NULL, weights_json TEXT NOT NULL, bias TEXT NOT NULL, step_index INTEGER NOT NULL, scaler_json TEXT NOT NULL, warp_score TEXT NOT NULL, parent_generation INTEGER NOT NULL, is_active INTEGER NOT NULL DEFAULT 1, created_ts INTEGER NOT NULL)",
    "CREATE TABLE IF NOT EXISTS firing_commits (batch_key TEXT PRIMARY KEY, generation INTEGER NOT NULL, payload_hash TEXT NOT NULL, status TEXT NOT NULL, sample_count INTEGER NOT NULL, created_ts INTEGER NOT NULL, result_json TEXT)",
    "CREATE TABLE IF NOT EXISTS retracted_cars (retraction_id INTEGER PRIMARY KEY AUTOINCREMENT, kiln_car_id TEXT NOT NULL, generation INTEGER NOT NULL, reason TEXT NOT NULL, created_ts INTEGER NOT NULL)",
    "CREATE TABLE IF NOT EXISTS ledger_head (singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1), active_generation INTEGER NOT NULL, epoch INTEGER NOT NULL, rule_version TEXT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS cycle_state (cycle_key TEXT PRIMARY KEY, base_generation INTEGER NOT NULL, rule_version TEXT NOT NULL, cutoff_ts INTEGER NOT NULL, status TEXT NOT NULL, chunk_count INTEGER NOT NULL DEFAULT 0, sample_count INTEGER NOT NULL DEFAULT 0, content_hash TEXT, final_generation INTEGER, grouping_mode TEXT, context_json TEXT NOT NULL DEFAULT '{}', created_ts INTEGER NOT NULL, updated_ts INTEGER NOT NULL)",
    "CREATE TABLE IF NOT EXISTS cycle_chunks (cycle_key TEXT NOT NULL, chunk_hash TEXT NOT NULL, submission_batch_key TEXT NOT NULL, accepted_count INTEGER NOT NULL, masked_padding INTEGER NOT NULL, masked_future INTEGER NOT NULL, masked_non_finite INTEGER NOT NULL, masked_duplicate INTEGER NOT NULL, cutoff_ts INTEGER NOT NULL, created_ts INTEGER NOT NULL, PRIMARY KEY (cycle_key, chunk_hash))",
    "CREATE TABLE IF NOT EXISTS cycle_samples (cycle_key TEXT NOT NULL, sample_key TEXT NOT NULL, kiln_car_id TEXT NOT NULL, saggar_pos INTEGER NOT NULL, sample_id TEXT NOT NULL, event_ts INTEGER NOT NULL, features_json TEXT NOT NULL, target TEXT NOT NULL, clay_batch_code TEXT NOT NULL, first_chunk_hash TEXT NOT NULL, created_ts INTEGER NOT NULL, PRIMARY KEY (cycle_key, sample_key))",
    "CREATE TABLE IF NOT EXISTS car_grouping_decisions (decision_id INTEGER PRIMARY KEY AUTOINCREMENT, cycle_key TEXT NOT NULL, rule_version TEXT NOT NULL, chosen_mode TEXT NOT NULL, reason_code TEXT NOT NULL, rationale TEXT NOT NULL, schedule_pressure TEXT NOT NULL, crosstalk_risk TEXT NOT NULL, scores_json TEXT NOT NULL, context_json TEXT NOT NULL DEFAULT '{}', created_ts INTEGER NOT NULL)",
    "CREATE INDEX IF NOT EXISTS idx_cycle_samples_cycle ON cycle_samples(cycle_key)",
    "CREATE INDEX IF NOT EXISTS idx_grouping_decisions_cycle ON car_grouping_decisions(cycle_key, decision_id)",
)

#: Columns added to older firing_commits databases by the forward migration.
_COMMIT_COLUMN_MIGRATIONS = ("result_json TEXT",)


class KilnCkptLedgerService:
    """Persists firing model checkpoints, idempotent commits, retractions, and rollbacks."""

    def __init__(
        self,
        db_path: str | Path = ":memory:",
        genesis_record: LedgerGenerationRecord | None = None,
    ) -> None:
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            str(db_path), timeout=5.0, isolation_level=None, check_same_thread=False
        )
        self._conn.row_factory = sqlite3.Row
        self._journal_mode = self._init_schema()
        self._ensure_genesis(genesis_record)

    @property
    def journal_mode(self) -> str:
        return self._journal_mode

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    @contextmanager
    def _write_tx(self) -> Iterator[None]:
        """Serialize writes inside an explicit SQLite BEGIN IMMEDIATE transaction."""
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                yield
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def _init_schema(self) -> str:
        with self._lock:
            row = self._conn.execute("PRAGMA journal_mode=WAL").fetchone()
            mode = str(row[0]).lower() if row else "memory"
            self._conn.execute("PRAGMA synchronous=NORMAL")
            self._conn.execute("PRAGMA busy_timeout=5000")
        with self._write_tx():
            for stmt in _SCHEMA_SQL:
                self._conn.execute(stmt)
            self._migrate_commit_columns()
        return mode

    def _migrate_commit_columns(self) -> None:
        """Add forward-compatible columns to databases created by older builds."""
        existing = {
            str(row[1])
            for row in self._conn.execute("PRAGMA table_info(firing_commits)").fetchall()
        }
        for column_decl in _COMMIT_COLUMN_MIGRATIONS:
            column_name = column_decl.split()[0]
            if column_name not in existing:
                self._conn.execute(
                    f"ALTER TABLE firing_commits ADD COLUMN {column_decl}"
                )

    def _ensure_genesis(self, genesis: LedgerGenerationRecord | None) -> None:
        seed = genesis or LedgerGenerationRecord(
            0, "kiln-rule-v1", (Decimal("0.35"), Decimal("-0.20"), Decimal("0.45"), Decimal("0.18")),
            Decimal("9.60"), 0, (Decimal("0"),) * 4, (Decimal("1"),) * 4, Decimal("0"), -1, int(time.time()),
        )
        with self._write_tx():
            head = self._conn.execute(
                "SELECT active_generation FROM ledger_head WHERE singleton_id = 1"
            ).fetchone()
            if head is None:
                self._insert_generation_row(seed)
                self._conn.execute(
                    "INSERT INTO ledger_head (singleton_id, active_generation, epoch, rule_version) "
                    "VALUES (1, ?, 1, ?)",
                    (seed.generation, seed.rule_version),
                )

    def _insert_generation_row(self, rec: LedgerGenerationRecord) -> None:
        scaler_json = json.dumps({"means": [str(v) for v in rec.scaler_means], "stds": [str(v) for v in rec.scaler_stds]})
        self._conn.execute(
            "INSERT OR REPLACE INTO kiln_generations (generation, rule_version, weights_json, bias, step_index, scaler_json, warp_score, parent_generation, is_active, created_ts) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, ?)",
            (rec.generation, rec.rule_version, json.dumps([str(w) for w in rec.weights]), str(rec.bias), rec.step_index, scaler_json, str(rec.warp_score), rec.parent_generation, rec.created_ts),
        )

    def _row_to_record(self, row: sqlite3.Row) -> LedgerGenerationRecord:
        w = [Decimal(x) for x in json.loads(row["weights_json"])]
        sc = json.loads(row["scaler_json"])
        m, s = [Decimal(x) for x in sc["means"]], [Decimal(x) for x in sc["stds"]]
        return LedgerGenerationRecord(
            int(row["generation"]), str(row["rule_version"]), (w[0], w[1], w[2], w[3]),
            Decimal(row["bias"]), int(row["step_index"]), (m[0], m[1], m[2], m[3]),
            (s[0], s[1], s[2], s[3]), Decimal(row["warp_score"]),
            int(row["parent_generation"]), int(row["created_ts"]),
        )

    def _read_head(self) -> tuple[int, int, str]:
        head = self._conn.execute(
            "SELECT active_generation, epoch, rule_version FROM ledger_head WHERE singleton_id = 1"
        ).fetchone()
        assert head is not None
        return int(head["active_generation"]), int(head["epoch"]), str(head["rule_version"])

    def get_generation(self, generation: int) -> LedgerGenerationRecord:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM kiln_generations WHERE generation = ?", (generation,)
            ).fetchone()
            if row is None:
                raise LedgerNotFoundError(f"Generation {generation} not found in ledger")
            return self._row_to_record(row)

    def lookup_commit(self, batch_key: str) -> CommitReceipt | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM firing_commits WHERE batch_key = ?", (batch_key,)
            ).fetchone()
            if row is None:
                return None
            _, epoch, _ = self._read_head()
            return CommitReceipt(
                str(row["batch_key"]), int(row["generation"]), epoch,
                str(row["payload_hash"]), str(row["status"]), int(row["sample_count"]),
            )

    def get_commit_result_json(self, batch_key: str) -> str | None:
        """Return the stored execution-result JSON for a committed batch."""
        with self._lock:
            row = self._conn.execute(
                "SELECT result_json FROM firing_commits WHERE batch_key = ?", (batch_key,)
            ).fetchone()
            return None if row is None or row["result_json"] is None else str(row["result_json"])

    def replay_receipt_if_hash_matches(
        self, batch_key: str, payload_hash: str
    ) -> CommitReceipt | None:
        """Return an idempotent replay receipt when a committed key matches.

        Raises :class:`IdempotencyPayloadConflictError` when the key exists with a
        different canonical content hash. Returns ``None`` for unknown keys.
        """
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM firing_commits WHERE batch_key = ?", (batch_key,)
            ).fetchone()
            if row is None:
                return None
            if str(row["payload_hash"]) != payload_hash:
                raise IdempotencyPayloadConflictError(
                    f"Batch key '{batch_key}' committed with conflicting payload hash"
                )
            _, epoch, _ = self._read_head()
            return CommitReceipt(
                str(row["batch_key"]), int(row["generation"]), epoch,
                payload_hash, "idempotent_replay", int(row["sample_count"]),
            )

    def commit_generation(
        self,
        batch_key: str,
        payload_hash: str,
        expected_generation: int,
        record: LedgerGenerationRecord,
        sample_count: int,
        result_json: str | None = None,
    ) -> CommitReceipt:
        """Atomically persist a generation with idempotency and optimistic locking."""
        with self._write_tx():
            active_gen, epoch, _ = self._read_head()
            existing = self._conn.execute("SELECT * FROM firing_commits WHERE batch_key = ?", (batch_key,)).fetchone()
            if existing is not None:
                if str(existing["payload_hash"]) == payload_hash:
                    return CommitReceipt(batch_key, int(existing["generation"]), epoch, payload_hash, "idempotent_replay", int(existing["sample_count"]))
                raise IdempotencyPayloadConflictError(f"Batch key '{batch_key}' committed with conflicting payload hash")
            if active_gen != expected_generation:
                raise OptimisticGenerationConflictError(f"Expected generation {expected_generation}, active {active_gen}")

            next_epoch = epoch + 1
            self._insert_generation_row(record)
            self._conn.execute(
                "INSERT INTO firing_commits (batch_key, generation, payload_hash, status, sample_count, created_ts, result_json) VALUES (?, ?, ?, 'committed', ?, ?, ?)",
                (batch_key, record.generation, payload_hash, sample_count, record.created_ts, result_json),
            )
            self._conn.execute(
                "UPDATE ledger_head SET active_generation = ?, epoch = ?, rule_version = ? WHERE singleton_id = 1",
                (record.generation, next_epoch, record.rule_version),
            )
            return CommitReceipt(batch_key, record.generation, next_epoch, payload_hash, "committed", sample_count)

    def retract_kiln_car(
        self, kiln_car_id: str, expected_generation: int, reason: str = "late_car_inspection_retraction", created_ts: int | None = None
    ) -> RetractionEntry:
        """Record a late kiln-car retraction under optimistic generation locking."""
        ts = int(time.time()) if created_ts is None else created_ts
        with self._write_tx():
            active_gen, epoch, _ = self._read_head()
            if active_gen != expected_generation:
                raise OptimisticGenerationConflictError(f"Retraction expected generation {expected_generation}, active {active_gen}")
            cur = self._conn.execute(
                "INSERT INTO retracted_cars (kiln_car_id, generation, reason, created_ts) VALUES (?, ?, ?, ?)",
                (kiln_car_id, active_gen, reason, ts),
            )
            self._conn.execute("UPDATE ledger_head SET epoch = ? WHERE singleton_id = 1", (epoch + 1,))
            return RetractionEntry(int(cur.lastrowid or 0), kiln_car_id, active_gen, reason, ts)

    def rollback_to_generation(self, target_generation: int, expected_generation: int) -> RollbackRecord:
        """Roll the ledger head back to target_generation and fence superseded commits."""
        with self._write_tx():
            active_gen, epoch, _ = self._read_head()
            if active_gen != expected_generation:
                raise OptimisticGenerationConflictError(f"Rollback expected generation {expected_generation}, active {active_gen}")
            target_row = self._conn.execute("SELECT * FROM kiln_generations WHERE generation = ?", (target_generation,)).fetchone()
            if target_row is None:
                raise LedgerNotFoundError(f"Generation {target_generation} does not exist")
            if target_generation > active_gen:
                raise ValueError(f"Cannot roll forward from {active_gen} to {target_generation}")

            self._conn.execute("UPDATE kiln_generations SET is_active = CASE WHEN generation <= ? THEN 1 ELSE 0 END", (target_generation,))
            cur = self._conn.execute("UPDATE firing_commits SET status = 'rolled_back' WHERE generation > ? AND status = 'committed'", (target_generation,))
            restored = self._row_to_record(target_row)
            next_epoch = epoch + 1
            self._conn.execute(
                "UPDATE ledger_head SET active_generation = ?, epoch = ?, rule_version = ? WHERE singleton_id = 1",
                (restored.generation, next_epoch, restored.rule_version),
            )
            return RollbackRecord(active_gen, restored.generation, next_epoch, restored.rule_version, restored, max(0, cur.rowcount))

    def get_state_view(self) -> LedgerStateView:
        """Return a consistent read view of the ledger head and active generation."""
        with self._lock:
            active_gen, epoch, rule_ver = self._read_head()
            active_row = self._conn.execute(
                "SELECT * FROM kiln_generations WHERE generation = ?", (active_gen,)
            ).fetchone()
            assert active_row is not None
            cnt_row = self._conn.execute(
                "SELECT COUNT(*) AS cnt FROM firing_commits WHERE status = 'committed'"
            ).fetchone()
            retr_rows = self._conn.execute(
                "SELECT * FROM retracted_cars ORDER BY retraction_id ASC"
            ).fetchall()
            retractions = tuple(
                RetractionEntry(
                    int(r["retraction_id"]), str(r["kiln_car_id"]),
                    int(r["generation"]), str(r["reason"]), int(r["created_ts"]),
                )
                for r in retr_rows
            )
            decision_rows = self._conn.execute(
                "SELECT * FROM car_grouping_decisions ORDER BY decision_id ASC"
            ).fetchall()
            decisions = tuple(self._row_to_grouping_decision(r) for r in decision_rows)
            cycle_rows = self._conn.execute(
                "SELECT * FROM cycle_state ORDER BY created_ts ASC, cycle_key ASC"
            ).fetchall()
            cycles = tuple(self._row_to_cycle_state(r) for r in cycle_rows)
            return LedgerStateView(
                active_gen, epoch, rule_ver, self._journal_mode,
                self._row_to_record(active_row), int(cnt_row["cnt"]) if cnt_row else 0,
                retractions, decisions, cycles,
            )

    # ------------------------------------------------------------------
    # Kiln-cycle resume accumulation (crash-safe chunk reassembly)
    # ------------------------------------------------------------------

    def _row_to_cycle_state(self, row: sqlite3.Row) -> CycleStateRecord:
        return CycleStateRecord(
            str(row["cycle_key"]), int(row["base_generation"]), str(row["rule_version"]),
            int(row["cutoff_ts"]), str(row["status"]), int(row["chunk_count"]),
            int(row["sample_count"]),
            str(row["content_hash"]) if row["content_hash"] is not None else None,
            int(row["final_generation"]) if row["final_generation"] is not None else None,
            str(row["grouping_mode"]) if row["grouping_mode"] is not None else None,
            str(row["context_json"] or "{}"), int(row["created_ts"]), int(row["updated_ts"]),
        )

    def _row_to_grouping_decision(self, row: sqlite3.Row) -> GroupingDecisionRecord:
        return GroupingDecisionRecord(
            int(row["decision_id"]), str(row["cycle_key"]), str(row["rule_version"]),
            str(row["chosen_mode"]), str(row["reason_code"]), str(row["rationale"]),
            Decimal(str(row["schedule_pressure"])), Decimal(str(row["crosstalk_risk"])),
            str(row["scores_json"] or "{}"), str(row["context_json"] or "{}"),
            int(row["created_ts"]),
        )

    def get_cycle_state(self, cycle_key: str) -> CycleStateRecord | None:
        """Return persisted resume state for one kiln cycle."""
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM cycle_state WHERE cycle_key = ?", (cycle_key,)
            ).fetchone()
            return None if row is None else self._row_to_cycle_state(row)

    def list_cycle_samples(self, cycle_key: str) -> tuple[CycleSampleRecord, ...]:
        """Return all persisted canonical samples of a cycle in canonical order."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM cycle_samples WHERE cycle_key = ?", (cycle_key,)
            ).fetchall()
        records = []
        for row in rows:
            feats = [Decimal(x) for x in json.loads(row["features_json"])]
            records.append(
                CycleSampleRecord(
                    str(row["cycle_key"]), str(row["sample_key"]), str(row["kiln_car_id"]),
                    int(row["saggar_pos"]), str(row["sample_id"]), int(row["event_ts"]),
                    (feats[0], feats[1], feats[2], feats[3]), Decimal(str(row["target"])),
                    str(row["clay_batch_code"]),
                )
            )
        records.sort(key=lambda r: (r.kiln_car_id, r.saggar_pos, r.sample_id))
        return tuple(records)

    def record_cycle_chunk(
        self,
        *,
        cycle_key: str,
        chunk_hash: str,
        submission_batch_key: str,
        cutoff_ts: int,
        base_generation: int,
        rule_version: str,
        report: object,
        samples: Sequence[object],
        context_json: str = "{}",
        created_ts: int | None = None,
    ) -> CycleChunkAck:
        """Persist one screened fragment and merge its canonical samples.

        Chunks are idempotent by their canonical content hash: re-delivering the
        same fragment (even with extra padding/expired rows) is a no-op ack.
        Sample rows are deduplicated by ``(cycle_key, sample_key)`` first-wins.
        """
        ts = int(time.time()) if created_ts is None else created_ts
        feature_count = 4
        with self._write_tx():
            state_row = self._conn.execute(
                "SELECT * FROM cycle_state WHERE cycle_key = ?", (cycle_key,)
            ).fetchone()
            if state_row is None:
                self._conn.execute(
                    "INSERT INTO cycle_state (cycle_key, base_generation, rule_version, cutoff_ts, status, "
                    "chunk_count, sample_count, content_hash, final_generation, grouping_mode, context_json, "
                    "created_ts, updated_ts) VALUES (?, ?, ?, ?, 'open', 0, 0, NULL, NULL, NULL, ?, ?, ?)",
                    (cycle_key, base_generation, rule_version, cutoff_ts, context_json, ts, ts),
                )
            elif str(state_row["status"]) == "finalized":
                # A *new* fragment after finalization is rejected; a re-delivery
                # of an already-known fragment hash falls through to the idempotent
                # chunk acknowledgement below (and the caller may re-finalize).
                existing_final_chunk = self._conn.execute(
                    "SELECT 1 FROM cycle_chunks WHERE cycle_key = ? AND chunk_hash = ?",
                    (cycle_key, chunk_hash),
                ).fetchone()
                if existing_final_chunk is None:
                    raise IdempotencyPayloadConflictError(
                        f"Cycle '{cycle_key}' is already finalized at generation "
                        f"{state_row['final_generation']}; new fragments are not accepted"
                    )

            existing_chunk = self._conn.execute(
                "SELECT chunk_hash FROM cycle_chunks WHERE cycle_key = ? AND chunk_hash = ?",
                (cycle_key, chunk_hash),
            ).fetchone()
            if existing_chunk is not None:
                state = self._row_to_cycle_state(
                    self._conn.execute("SELECT * FROM cycle_state WHERE cycle_key = ?", (cycle_key,)).fetchone()
                )
                return CycleChunkAck(
                    cycle_key, chunk_hash, False, 0, state.sample_count, state.chunk_count,
                    state.status, state.base_generation,
                )

            inserted = 0
            for sample in samples:
                features = tuple(str(v) for v in sample.features)
                cur = self._conn.execute(
                    "INSERT OR IGNORE INTO cycle_samples (cycle_key, sample_key, kiln_car_id, saggar_pos, "
                    "sample_id, event_ts, features_json, target, clay_batch_code, first_chunk_hash, created_ts) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        cycle_key, self._key_text(sample.canonical_key),
                        sample.kiln_car_id, int(sample.saggar_pos), sample.sample_id, int(sample.event_ts),
                        json.dumps(features, separators=(",", ":")), str(sample.target),
                        sample.clay_batch_code, chunk_hash, ts,
                    ),
                )
                inserted += int(cur.rowcount or 0)

            self._conn.execute(
                "INSERT INTO cycle_chunks (cycle_key, chunk_hash, submission_batch_key, accepted_count, "
                "masked_padding, masked_future, masked_non_finite, masked_duplicate, cutoff_ts, created_ts) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    cycle_key, chunk_hash, submission_batch_key, int(report.accepted_count),
                    int(report.masked_padding), int(report.masked_future_causal),
                    int(report.masked_non_finite), int(report.masked_duplicate_key),
                    cutoff_ts, ts,
                ),
            )
            count_row = self._conn.execute(
                "SELECT COUNT(*) AS cnt FROM cycle_samples WHERE cycle_key = ?", (cycle_key,)
            ).fetchone()
            sample_count = int(count_row["cnt"]) if count_row else 0
            self._conn.execute(
                "UPDATE cycle_state SET chunk_count = chunk_count + 1, sample_count = ?, "
                "cutoff_ts = ?, context_json = ?, updated_ts = ? WHERE cycle_key = ?",
                (sample_count, cutoff_ts, context_json, ts, cycle_key),
            )
            state = self._row_to_cycle_state(
                self._conn.execute("SELECT * FROM cycle_state WHERE cycle_key = ?", (cycle_key,)).fetchone()
            )
            return CycleChunkAck(
                cycle_key, chunk_hash, True, inserted, state.sample_count, state.chunk_count,
                state.status, state.base_generation,
            )

    @staticmethod
    def _key_text(key: tuple[str, int, str]) -> str:
        return "\x1f".join((key[0], str(int(key[1])), key[2]))

    def list_cycle_chunks(self, cycle_key: str) -> tuple[CycleChunkRecord, ...]:
        """Return fragment audit rows for one cycle."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM cycle_chunks WHERE cycle_key = ? ORDER BY created_ts ASC, rowid ASC",
                (cycle_key,),
            ).fetchall()
        return tuple(
            CycleChunkRecord(
                str(r["cycle_key"]), str(r["chunk_hash"]), str(r["submission_batch_key"]),
                int(r["accepted_count"]), int(r["masked_padding"]), int(r["masked_future"]),
                int(r["masked_non_finite"]), int(r["masked_duplicate"]), int(r["cutoff_ts"]),
                int(r["created_ts"]),
            )
            for r in rows
        )

    def commit_cycle_finalization(
        self,
        *,
        cycle_key: str,
        content_hash: str,
        expected_generation: int,
        record: LedgerGenerationRecord,
        sample_count: int,
        grouping_mode: str,
        result_json: str | None,
        grouping_decision: GroupingDecisionRecord | None = None,
        created_ts: int | None = None,
    ) -> CommitReceipt:
        """Commit the single whole-kiln generation for a completed cycle.

        The cycle key doubles as the idempotent ``firing_commits`` key, so a
        re-finalization with identical canonical content replays the original
        receipt without advancing the generation. The grouping verdict is
        appended to the audit table inside the same write transaction.
        """
        ts = int(created_ts) if created_ts is not None else int(record.created_ts)
        with self._write_tx():
            state_row = self._conn.execute(
                "SELECT * FROM cycle_state WHERE cycle_key = ?", (cycle_key,)
            ).fetchone()
            if state_row is None:
                raise CycleNotFoundError(f"Kiln cycle '{cycle_key}' has no buffered fragments")
            active_gen, epoch, _ = self._read_head()

            existing = self._conn.execute(
                "SELECT * FROM firing_commits WHERE batch_key = ?", (cycle_key,)
            ).fetchone()
            if existing is not None:
                if str(existing["payload_hash"]) == content_hash:
                    self._conn.execute(
                        "UPDATE cycle_state SET status = 'finalized', content_hash = ?, "
                        "final_generation = ?, grouping_mode = ?, updated_ts = ? WHERE cycle_key = ?",
                        (content_hash, int(existing["generation"]), grouping_mode, ts, cycle_key),
                    )
                    return CommitReceipt(
                        cycle_key, int(existing["generation"]), epoch, content_hash,
                        "idempotent_replay", int(existing["sample_count"]),
                    )
                raise IdempotencyPayloadConflictError(
                    f"Cycle '{cycle_key}' finalized with a conflicting whole-cycle hash"
                )

            if active_gen != expected_generation:
                raise OptimisticGenerationConflictError(
                    f"Cycle '{cycle_key}' expects base generation {expected_generation}, active {active_gen}"
                )

            next_epoch = epoch + 1
            final_record = LedgerGenerationRecord(
                record.generation, record.rule_version, record.weights, record.bias,
                record.step_index, record.scaler_means, record.scaler_stds, record.warp_score,
                record.parent_generation, ts,
            )
            self._insert_generation_row(final_record)
            self._conn.execute(
                "INSERT INTO firing_commits (batch_key, generation, payload_hash, status, sample_count, created_ts, result_json) "
                "VALUES (?, ?, ?, 'committed', ?, ?, ?)",
                (cycle_key, final_record.generation, content_hash, sample_count, ts, result_json),
            )
            self._conn.execute(
                "UPDATE ledger_head SET active_generation = ?, epoch = ?, rule_version = ? WHERE singleton_id = 1",
                (final_record.generation, next_epoch, final_record.rule_version),
            )
            self._conn.execute(
                "UPDATE cycle_state SET status = 'finalized', content_hash = ?, final_generation = ?, "
                "grouping_mode = ?, sample_count = ?, updated_ts = ? WHERE cycle_key = ?",
                (content_hash, final_record.generation, grouping_mode, sample_count, ts, cycle_key),
            )
            if grouping_decision is not None:
                self._conn.execute(
                    "INSERT INTO car_grouping_decisions (cycle_key, rule_version, chosen_mode, reason_code, rationale, "
                    "schedule_pressure, crosstalk_risk, scores_json, context_json, created_ts) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        grouping_decision.cycle_key, grouping_decision.rule_version,
                        grouping_decision.chosen_mode, grouping_decision.reason_code,
                        grouping_decision.rationale, str(grouping_decision.schedule_pressure),
                        str(grouping_decision.crosstalk_risk), grouping_decision.scores_json,
                        grouping_decision.context_json, grouping_decision.created_ts or ts,
                    ),
                )
            return CommitReceipt(cycle_key, final_record.generation, next_epoch, content_hash, "committed", sample_count)

    def record_grouping_decision(
        self,
        decision: GroupingDecisionRecord | None = None,
        *,
        cycle_key: str = "",
        rule_version: str = "kiln-rule-v1",
        chosen_mode: str = "",
        reason_code: str = "",
        rationale: str = "",
        schedule_pressure: Decimal | str = Decimal("0"),
        crosstalk_risk: Decimal | str = Decimal("0"),
        scores_json: str = "{}",
        context_json: str = "{}",
        created_ts: int | None = None,
    ) -> int:
        """Append an immutable mixed/separate grouping decision to the audit log."""
        ts = int(time.time()) if created_ts is None else created_ts
        if decision is not None:
            params = (
                decision.cycle_key, decision.rule_version, decision.chosen_mode, decision.reason_code,
                decision.rationale, str(decision.schedule_pressure), str(decision.crosstalk_risk),
                decision.scores_json, decision.context_json, decision.created_ts or ts,
            )
        else:
            params = (
                cycle_key, rule_version, chosen_mode, reason_code, rationale,
                str(schedule_pressure), str(crosstalk_risk), scores_json, context_json, ts,
            )
        with self._write_tx():
            cur = self._conn.execute(
                "INSERT INTO car_grouping_decisions (cycle_key, rule_version, chosen_mode, reason_code, rationale, "
                "schedule_pressure, crosstalk_risk, scores_json, context_json, created_ts) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                params,
            )
            return int(cur.lastrowid or 0)

    def list_grouping_decisions(self, cycle_key: str | None = None) -> tuple[GroupingDecisionRecord, ...]:
        """Return grouping audit decisions, optionally filtered by cycle key."""
        with self._lock:
            if cycle_key is None:
                rows = self._conn.execute(
                    "SELECT * FROM car_grouping_decisions ORDER BY decision_id ASC"
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM car_grouping_decisions WHERE cycle_key = ? ORDER BY decision_id ASC",
                    (cycle_key,),
                ).fetchall()
        return tuple(self._row_to_grouping_decision(r) for r in rows)
