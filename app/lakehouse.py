"""Medallion Lakehouse (Bronze -> Quality Contracts -> Silver SQLite/Partitioned -> Gold SQL Marts)."""

from __future__ import annotations

import gzip
import json
import random
import sqlite3
import time
from pathlib import Path
from typing import Any

from .contracts import validate_batch


class MedallionLakehouse:
    def __init__(self, data_dir: Path | None = None) -> None:
        self.data_dir = data_dir
        self.conn = sqlite3.connect(":memory:", check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.seen_ids: set[str] = set()
        self.batch_num = 0
        self.total_bronze = 0
        self.total_silver = 0
        self.total_quarantine = 0
        self.rule_totals: dict[str, int] = {"null_field": 0, "negative_amount": 0, "duplicate_id": 0, "future_timestamp": 0}
        self._init_schema()

    def _init_schema(self) -> None:
        self.conn.executescript(
            """
            CREATE TABLE silver_orders (
                event_id TEXT PRIMARY KEY,
                user_id TEXT NOT NULL,
                region TEXT NOT NULL,
                category TEXT NOT NULL,
                amount REAL NOT NULL,
                event_ts REAL NOT NULL,
                batch_id INTEGER NOT NULL
            );
            CREATE TABLE dead_letter_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT,
                region TEXT,
                amount REAL,
                violation_rule TEXT NOT NULL,
                batch_id INTEGER NOT NULL
            );
            """
        )
        self.conn.commit()

    def ingest_micro_batch(self, batch_size: int = 40, inject_dirty: bool = True, seed: int | None = None) -> dict[str, Any]:
        self.batch_num += 1
        rng = random.Random(seed if seed is not None else self.batch_num * 31)
        now = time.time()
        regions = ["ap-south-hyd", "us-east", "eu-west", "ap-sg"]
        cats = ["compute", "storage", "inference", "vector-db"]

        raw_events: list[dict[str, Any]] = []
        for i in range(batch_size):
            ev: dict[str, Any] = {
                "event_id": f"evt-{self.batch_num}-{i}",
                "user_id": f"usr-{rng.randint(100, 140)}",
                "region": rng.choice(regions),
                "category": rng.choice(cats),
                "amount": round(rng.uniform(12.0, 240.0), 2),
                "event_ts": now - rng.uniform(0.0, 15.0),
            }
            if inject_dirty:
                if i == 2:
                    ev["amount"] = -19.5  # negative amount violation
                elif i == 5:
                    ev["user_id"] = None  # null field violation
                elif i == 8 and raw_events:
                    ev["event_id"] = raw_events[0]["event_id"]  # duplicate id violation
                elif i == 11:
                    ev["event_ts"] = now + 7200.0  # future timestamp SLA violation
            raw_events.append(ev)

        if self.data_dir is not None:
            part_dir = self.data_dir / f"bronze_batch_{self.batch_num}.jsonl.gz"
            part_dir.parent.mkdir(parents=True, exist_ok=True)
            with gzip.open(part_dir, "wt", encoding="utf-8") as f:
                for row in raw_events:
                    f.write(json.dumps(row) + "\n")

        clean, quarantine, counts = validate_batch(raw_events, self.seen_ids, max_ts=now)
        self.total_bronze += len(raw_events)
        self.total_silver += len(clean)
        self.total_quarantine += len(quarantine)
        for k, v in counts.items():
            self.rule_totals[k] = self.rule_totals.get(k, 0) + v

        self.conn.executemany(
            "INSERT INTO silver_orders (event_id, user_id, region, category, amount, event_ts, batch_id) VALUES (?, ?, ?, ?, ?, ?, ?)",
            [(e["event_id"], e["user_id"], e["region"], e["category"], float(e["amount"]), float(e["event_ts"]), self.batch_num) for e in clean],
        )
        self.conn.executemany(
            "INSERT INTO dead_letter_events (event_id, region, amount, violation_rule, batch_id) VALUES (?, ?, ?, ?, ?)",
            [(q.get("event_id"), q.get("region"), q.get("amount"), q["violation_rule"], self.batch_num) for q in quarantine],
        )
        self.conn.commit()
        return self.snapshot()

    def snapshot(self) -> dict[str, Any]:
        gold_regions = [
            dict(r)
            for r in self.conn.execute(
                "SELECT region, COUNT(*) AS orders, ROUND(SUM(amount), 2) AS revenue, ROUND(AVG(amount), 2) AS avg_order FROM silver_orders GROUP BY region ORDER BY revenue DESC"
            ).fetchall()
        ]
        recent_dlq = [
            dict(r)
            for r in self.conn.execute(
                "SELECT event_id, region, amount, violation_rule, batch_id FROM dead_letter_events ORDER BY id DESC LIMIT 8"
            ).fetchall()
        ]
        pass_rate = round((self.total_silver / self.total_bronze) * 100.0, 1) if self.total_bronze else 100.0
        return {
            "batches": self.batch_num,
            "bronze_rows": self.total_bronze,
            "silver_rows": self.total_silver,
            "quarantined_rows": self.total_quarantine,
            "pass_rate_pct": pass_rate,
            "rule_totals": self.rule_totals,
            "gold_regions": gold_regions,
            "recent_dlq": recent_dlq,
        }
