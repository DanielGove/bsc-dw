#!/usr/bin/env python3
"""Minimal causal BSC backtest harness."""
import argparse
import importlib
import json
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from deepwater.platform import Platform

root = Path(__file__).resolve().parent.parent
if str(root) not in sys.path:
    sys.path.insert(0, str(root))

from backtest import noop
from backtest.feeds import get_execution_writer_named, get_intent_writer_named
from backtest.strategy import normalize_intents, resolve_strategy_method


def _detect_proc_scale(sample_raw: int) -> int:
    return 1000 if sample_raw > 10**17 else 1


def _to_proc_us(raw_value: int, scale: int) -> int:
    return int(raw_value) // scale


def _processed_field(field_names: Tuple[str, ...]) -> str:
    if "processed_time" in field_names:
        return "processed_time"
    if "processed_us" in field_names:
        return "processed_us"
    raise ValueError("feed is missing processed timestamp field")


def _event_index(field_names: Tuple[str, ...], idx_proc: int) -> int:
    for name in ("event_time", "snapshot_time", "event_us"):
        if name in field_names:
            return field_names.index(name)
    return idx_proc


def _fixed_bytes(value: str, size: int) -> bytes:
    return value.encode("utf-8")[:size].ljust(size, b"\0")


def _git_commit_or_unknown() -> str:
    try:
        return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=str(root), stderr=subprocess.DEVNULL, text=True).strip()
    except Exception:
        return "unknown"


def _write_manifest(path: str, payload: dict) -> None:
    with open(path, "w", encoding="utf-8") as f:
        json.dump(payload, f, sort_keys=True, indent=2)


def load_strategy(name: str) -> Any:
    if ":" in name:
        mod_name, cls_name = name.split(":", 1)
        return getattr(importlib.import_module(mod_name), cls_name)()
    if name == "noop":
        return noop.Noop()
    raise ValueError(f"unknown strategy {name}")


def _extract_price(names: Tuple[str, ...], rec: tuple) -> float:
    for field in ("price", "fill_price"):
        if field in names:
            try:
                return float(rec[names.index(field)])
            except Exception:
                return 0.0
    return 0.0


def run(args):
    strat = load_strategy(args.strategy)
    strategy_name = strat.__class__.__name__.upper()

    subscriptions = list(strat.subscriptions())
    if not subscriptions:
        raise ValueError("strategy returned no subscriptions")

    outputs = list(strat.outputs())
    if len(outputs) != 1 or outputs[0].role != "intent":
        raise ValueError("strategy.outputs() must return exactly one intent output")

    market_subs = [s for s in subscriptions if s.method != "on_status"]
    status_subs = [s for s in subscriptions if s.method == "on_status"]
    if not market_subs:
        raise ValueError("strategy must define at least one market subscription")
    if not status_subs:
        raise ValueError("strategy must define an on_status subscription")

    output_base_path = str(args.output_base_path) if args.output_base_path else outputs[0].base_path
    intent_writer = get_intent_writer_named(Platform(base_path=output_base_path), outputs[0].feed)
    execution_feed = status_subs[0].feed
    execution_writer = get_execution_writer_named(Platform(base_path=output_base_path), execution_feed)

    status_callbacks = [resolve_strategy_method(strat, s.method) for s in status_subs]

    platform_cache: Dict[str, Platform] = {}
    anchor = market_subs[0]
    try:
        anchor_reader = platform_cache.setdefault(anchor.base_path, Platform(base_path=anchor.base_path)).create_reader(anchor.feed)
    except KeyError:
        print(f"Missing anchor feed '{anchor.feed}' under base_path '{anchor.base_path}'")
        return None
    anchor_names = tuple(anchor_reader.field_names)
    anchor_idx_proc = anchor_names.index(_processed_field(anchor_names))
    latest = anchor_reader.latest(seconds=max(1, int(args.seconds)))
    if not latest:
        print(f"No anchor data in last {args.seconds}s for {anchor.feed}")
        return None

    anchor_scale = _detect_proc_scale(int(latest[-1][anchor_idx_proc]))
    end_proc_us = int(args.window_end_processed_us) if args.window_end_processed_us is not None else _to_proc_us(latest[-1][anchor_idx_proc], anchor_scale)
    start_proc_us = int(args.window_start_processed_us) if args.window_start_processed_us is not None else end_proc_us - int(args.seconds * 1_000_000.0)

    records: List[Tuple[int, int, int, tuple, Tuple[str, ...], Any]] = []
    seq = 0

    for sub in market_subs:
        try:
            reader = platform_cache.setdefault(sub.base_path, Platform(base_path=sub.base_path)).create_reader(sub.feed)
        except KeyError:
            continue
        names = tuple(reader.field_names)
        proc_field = _processed_field(names)
        idx_proc = names.index(proc_field)
        idx_event = _event_index(names, idx_proc)

        latest_sub = reader.latest(seconds=max(1, int(args.seconds)))
        if not latest_sub:
            continue
        scale = _detect_proc_scale(int(latest_sub[-1][idx_proc]))

        rows = reader.range(start=start_proc_us * scale, end=(end_proc_us + 1) * scale, ts_key=proc_field)
        cb = resolve_strategy_method(strat, sub.method)
        for rec in rows:
            proc_us = _to_proc_us(int(rec[idx_proc]), scale)
            if proc_us < start_proc_us or proc_us > end_proc_us:
                continue
            seq += 1
            records.append((proc_us, seq, int(rec[idx_event]), rec, names, cb))

    records.sort(key=lambda x: (x[0], x[1]))

    events = 0
    intent_records = 0
    execution_records = 0
    status_callback_count = 0
    last_price = 0.0

    try:
        for proc_us, _, event_us, rec, names, cb in records:
            events += 1
            price = _extract_price(names, rec)
            if price > 0:
                last_price = price

            intents = normalize_intents(cb(rec))
            for intent in intents:
                side_token = b"B" if intent.side == "buy" else b"S"
                type_token = b"L" if intent.order_type == "limit" else b"M"

                intent_writer.write_values(
                    int(event_us),
                    int(proc_us),
                    _fixed_bytes(intent.product_id, 16),
                    side_token,
                    type_token,
                    float(intent.price),
                    float(intent.size),
                    _fixed_bytes(intent.tif, 8),
                    _fixed_bytes(intent.client_tag, 8),
                )
                intent_records += 1

                fill_price = float(intent.price if intent.price > 0 else last_price)
                exec_rec = (
                    int(event_us),
                    int(proc_us),
                    _fixed_bytes(f"E{execution_records+1:015d}", 16),
                    _fixed_bytes(strategy_name, 16),
                    _fixed_bytes(args.run_id.upper(), 16),
                    _fixed_bytes("FILL", 16),
                    side_token,
                    fill_price,
                    float(intent.size),
                    0.0,
                )
                execution_writer.write_values(*exec_rec)
                execution_records += 1

                for status_cb in status_callbacks:
                    status_cb(exec_rec)
                    status_callback_count += 1
    finally:
        try:
            intent_writer.close()
        except Exception:
            pass
        try:
            execution_writer.close()
        except Exception:
            pass

    summary = {
        "strategy": args.strategy,
        "run_id": args.run_id,
        "window": {
            "start_processed_us": start_proc_us,
            "end_processed_us": end_proc_us,
        },
        "events": events,
        "intent_feed": {"records": intent_records},
        "execution_feed": {"records": execution_records},
        "status_callbacks": status_callback_count,
    }

    if args.manifest_path:
        manifest = {
            "commit": _git_commit_or_unknown(),
            "args": {
                "strategy": args.strategy,
                "seconds": args.seconds,
                "run_id": args.run_id,
            },
            "summary": summary,
        }
        _write_manifest(args.manifest_path, manifest)

    print(summary)
    return summary


def parse_args():
    ap = argparse.ArgumentParser(description="BSC replay harness")
    ap.add_argument("--strategy", default="noop")
    ap.add_argument("--seconds", type=int, default=60)
    ap.add_argument("--run-id", default="RUN1")
    ap.add_argument("--manifest-path")
    ap.add_argument("--output-base-path")
    ap.add_argument("--window-start-processed-us", type=int)
    ap.add_argument("--window-end-processed-us", type=int)
    return ap.parse_args()


if __name__ == "__main__":
    run(parse_args())
