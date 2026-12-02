"""SQLite transactions protect release state, imported samples and audit records."""
import csv
import hashlib
import json
import math
import re
import sqlite3
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from .policy import DEFAULT_POLICY, STAGES, evaluate

HEADERS = ("sample_id", "stage", "variant", "status", "latency_ms")


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def digest(value):
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def read_csv(path):
    path = Path(path)
    if path.stat().st_size > 20_000_000:
        raise ValueError("CSV exceeds 20 MB.")
    with path.open(newline="", encoding="utf-8-sig") as source:
        reader = csv.DictReader(source, strict=True)
        if not reader.fieldnames or len(reader.fieldnames) != len(HEADERS) or set(reader.fieldnames) != set(HEADERS):
            raise ValueError("CSV headers must be: " + ", ".join(HEADERS))
        rows = []
        for row in reader:
            rows.append(validate_sample(row))
            if len(rows) > 100_000:
                raise ValueError("A batch supports at most 100,000 samples.")
        if not rows:
            raise ValueError("CSV has no request samples.")
        return rows


def validate_sample(row):
    if not isinstance(row, dict) or set(row) != set(HEADERS):
        raise ValueError("Unexpected sample fields.")
    sample_id = row["sample_id"]
    if not isinstance(sample_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,100}", sample_id):
        raise ValueError("sample_id must contain 1–100 letters, numbers, hyphens or underscores.")
    if str(row["stage"]) not in {str(stage) for stage in STAGES}:
        raise ValueError("stage must be 1, 5, 25 or 100.")
    if row["variant"] not in ("baseline", "candidate"):
        raise ValueError("variant must be baseline or candidate.")
    if not re.fullmatch(r"[1-5][0-9]{2}", str(row["status"])):
        raise ValueError("status must be an integer HTTP status from 100 to 599.")
    if isinstance(row["latency_ms"], bool):
        raise ValueError("latency_ms must be a positive finite number.")
    try:
        latency = float(row["latency_ms"])
    except (ValueError, TypeError):
        raise ValueError("latency_ms must be a positive finite number.") from None
    if not math.isfinite(latency) or not 0.001 <= latency <= 60_000:
        raise ValueError("latency_ms must be between 0.001 and 60000.")
    return {"sample_id": sample_id, "stage": int(row["stage"]), "variant": row["variant"], "status": int(row["status"]), "latency_ms": latency}


class Ledger:
    def __init__(self, database=":memory:"):
        if database != ":memory:":
            Path(database).parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(database, isolation_level=None, timeout=5)
        self.db.row_factory = sqlite3.Row
        self.db.executescript("""
            PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS releases(id TEXT PRIMARY KEY, state TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS samples(release_id TEXT NOT NULL, sample_id TEXT NOT NULL,
              stage INTEGER NOT NULL, variant TEXT NOT NULL, status INTEGER NOT NULL, latency_ms REAL NOT NULL,
              PRIMARY KEY(release_id,sample_id));
            CREATE INDEX IF NOT EXISTS samples_stage ON samples(release_id,stage);
            CREATE TABLE IF NOT EXISTS audit(release_id TEXT NOT NULL, seq INTEGER NOT NULL,
              event TEXT NOT NULL, payload TEXT NOT NULL, digest TEXT NOT NULL,
              PRIMARY KEY(release_id,seq));
        """)

    def close(self):
        self.db.close()

    @contextmanager
    def transaction(self):
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield
            self.db.execute("COMMIT")
        except Exception:
            self.db.execute("ROLLBACK")
            raise

    def state(self, release_id):
        row = self.db.execute("SELECT state FROM releases WHERE id=?", (release_id,)).fetchone()
        if not row:
            raise ValueError("Release not found.")
        return json.loads(row["state"])

    def samples(self, release_id, stage=None):
        sql = "SELECT sample_id,stage,variant,status,latency_ms FROM samples WHERE release_id=?"
        args = [release_id]
        if stage is not None:
            sql += " AND stage=?"
            args.append(stage)
        return [dict(row) for row in self.db.execute(sql + " ORDER BY sample_id", args)]

    def _record(self, state, event, detail):
        previous = self.db.execute("SELECT digest FROM audit WHERE release_id=? ORDER BY seq DESC LIMIT 1", (state["id"],)).fetchone()
        state["revision"] += 1
        payload = {"state": state, "detail": detail, "sample_digest": digest(self.samples(state["id"])), "recorded_at": datetime.now(timezone.utc).isoformat()}
        record_hash = digest({"seq": state["revision"], "event": event, "payload": payload, "previous": previous["digest"] if previous else "0" * 64})
        self.db.execute("INSERT INTO audit VALUES (?,?,?,?,?)", (state["id"], state["revision"], event, canonical(payload), record_hash))
        self.db.execute("UPDATE releases SET state=? WHERE id=?", (canonical(state), state["id"]))
        return state

    def create(self, service, stable, candidate):
        for value in (service, stable, candidate):
            if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9._-]{1,64}", value):
                raise ValueError("Names and versions require 1–64 letters, numbers, periods, hyphens or underscores.")
        if stable == candidate:
            raise ValueError("Stable and candidate versions must differ.")
        with self.transaction():
            state = {"id": uuid.uuid4().hex, "service": service, "stable": stable, "candidate": candidate,
                     "original_stable": stable, "stage_index": 0, "traffic_percent": STAGES[0],
                     "status": "collecting", "revision": 0, "policy": dict(DEFAULT_POLICY)}
            self.db.execute("INSERT INTO releases VALUES (?,?)", (state["id"], "{}"))
            return self._record(state, "release.created", {})

    def ingest(self, release_id, rows):
        if not isinstance(rows, list) or not 1 <= len(rows) <= 100_000:
            raise ValueError("Provide 1–100,000 samples.")
        clean = [validate_sample(row) for row in rows]
        with self.transaction():
            state = self.state(release_id)
            added = duplicates = 0
            for row in clean:
                old = self.db.execute("SELECT sample_id,stage,variant,status,latency_ms FROM samples WHERE release_id=? AND sample_id=?", (release_id, row["sample_id"])).fetchone()
                if old:
                    if dict(old) != row:
                        raise ValueError("Conflicting sample ID: " + row["sample_id"])
                    duplicates += 1
                    continue
                if state["status"] != "collecting" or row["stage"] != state["traffic_percent"]:
                    raise ValueError("New samples must belong to the currently collecting stage.")
                self.db.execute("INSERT INTO samples VALUES (?,?,?,?,?,?)", (release_id, row["sample_id"], row["stage"], row["variant"], row["status"], row["latency_ms"]))
                added += 1
            count = self.db.execute("SELECT count(*) AS n FROM samples WHERE release_id=?", (release_id,)).fetchone()["n"]
            if count > 200_000:
                raise ValueError("Release exceeds 200,000 stored samples.")
            if added:
                self._record(state, "samples.ingested", {"added": added, "duplicates": duplicates})
            return {"added": added, "duplicates": duplicates, "state": state}

    def evaluate(self, release_id):
        state = self.state(release_id)
        return evaluate(self.samples(release_id, state["traffic_percent"]), state["policy"])

    def apply(self, release_id, revision, abort_reason=None):
        with self.transaction():
            state = self.state(release_id)
            if type(revision) is not int or revision != state["revision"]:
                raise ValueError("Stale revision. Inspect current state and retry deliberately.")
            if state["status"] != "collecting":
                raise ValueError("Release is terminal.")
            if abort_reason is not None:
                if not isinstance(abort_reason, str) or not 1 <= len(abort_reason.strip()) <= 200:
                    raise ValueError("Abort reason must be 1–200 characters.")
                result = {"action": "abort", "reason": "operator_abort", "note": abort_reason.strip()}
            else:
                result = evaluate(self.samples(release_id, state["traffic_percent"]), state["policy"])
            if result["action"] == "abort":
                state["status"], state["traffic_percent"] = "aborted", 0
            elif result["action"] == "promote":
                if state["stage_index"] == len(STAGES) - 1:
                    state["status"], state["stable"] = "promoted", state["candidate"]
                else:
                    state["stage_index"] += 1
                    state["traffic_percent"] = STAGES[state["stage_index"]]
            self._record(state, "gate.applied", result)
            return {"evaluation": result, "state": state}

    def audit(self, release_id):
        with self.transaction():
            return self._audit(release_id)

    def _audit(self, release_id):
        previous = "0" * 64
        records = self.db.execute("SELECT seq,event,payload,digest FROM audit WHERE release_id=? ORDER BY seq", (release_id,)).fetchall()
        last = None
        for seq, row in enumerate(records, 1):
            payload = json.loads(row["payload"])
            expected = digest({"seq": seq, "event": row["event"], "payload": payload, "previous": previous})
            if row["seq"] != seq or row["digest"] != expected:
                raise ValueError("Audit chain mismatch.")
            previous, last = expected, payload
        if last is None or last["state"] != self.state(release_id):
            raise ValueError("State differs from the latest audit record.")
        if last["sample_digest"] != digest(self.samples(release_id)):
            raise ValueError("Stored samples differ from the audit digest.")
        return {"matched": True, "records": len(records), "chain_digest": previous, "samples": len(self.samples(release_id))}
