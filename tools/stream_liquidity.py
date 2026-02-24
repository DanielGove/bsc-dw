#!/usr/bin/env python3
"""Console liquidity stream reader from BSC pair-event feeds."""
import argparse
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable

from deepwater.platform import Platform


def _to_bytes(v) -> bytes:
    if isinstance(v, bytes):
        return v
    if isinstance(v, memoryview):
        return v.tobytes()
    if isinstance(v, bytearray):
        return bytes(v)
    if isinstance(v, str):
        s = v[2:] if v.startswith("0x") else v
        return bytes.fromhex(s)
    return bytes(v)


def _decode_fixed_ascii(v) -> str:
    raw = _to_bytes(v)
    return raw.split(b"\x00", 1)[0].decode("ascii", "ignore")


def _fmt_event_time(raw: int) -> str:
    x = int(raw)
    if x > 10**17:
        sec = x / 1_000_000_000.0
    elif x > 10**14:
        sec = x / 1_000_000.0
    elif x > 10**11:
        sec = x / 1_000.0
    else:
        sec = float(x)
    return datetime.fromtimestamp(sec, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _event_type_chr(v) -> str:
    raw = _to_bytes(v)[:1]
    return raw.decode("ascii", "ignore") if raw else "?"


def _line(rec: tuple, idx: dict[str, int]) -> str:
    event_time = int(rec[idx["event_time"]])
    block = int(rec[idx["block_number"]])
    event_type = _event_type_chr(rec[idx["event_type"]])
    reserve0 = float(rec[idx["reserve0"]])
    reserve1 = float(rec[idx["reserve1"]])
    price = float(rec[idx["price"]])
    token0 = _decode_fixed_ascii(rec[idx["token0"]])
    token1 = _decode_fixed_ascii(rec[idx["token1"]])
    k = reserve0 * reserve1
    return (
        f"{_fmt_event_time(event_time)}Z  "
        f"blk={block:<10d}  "
        f"type={event_type}  "
        f"{token0}/{token1:<10}  "
        f"r0={reserve0:>14.6f}  "
        f"r1={reserve1:>14.6f}  "
        f"px={price:>14.8f}  "
        f"k={k:>16.4f}"
    )


def _print_rows(rows: Iterable[tuple], idx: dict[str, int], sync_only: bool) -> None:
    for rec in rows:
        event_type = _event_type_chr(rec[idx["event_type"]])
        if sync_only and event_type != "S":
            continue
        print(_line(rec, idx), flush=True)


def main() -> None:
    ap = argparse.ArgumentParser(description="Stream liquidity levels from BSC pair-event feeds")
    ap.add_argument("--base-path", default="data/bsc-main", help="Deepwater base path")
    ap.add_argument("--tag", default="PCS_V2_WBNB_USDT", help="Pair tag, used if --feed not set")
    ap.add_argument("--feed", default="", help="Full feed name (overrides --tag)")
    ap.add_argument("--list", action="store_true", help="List available pair-event feeds and exit")
    ap.add_argument("--last", type=int, default=5, help="Print last N rows before live streaming")
    ap.add_argument("--latest-seconds", type=float, default=600.0, help="Window used to fetch --last rows")
    ap.add_argument("--all-events", action="store_true", help="Include swap/mint/burn rows (default shows sync only)")
    ap.add_argument("--no-follow", action="store_true", help="Exit after printing --last rows")
    args = ap.parse_args()

    base_path = str(Path(args.base_path))
    platform = Platform(base_path=base_path)

    if args.list:
        feeds = sorted(f for f in platform.list_feeds() if f.startswith("BSC-PEV-"))
        for f in feeds:
            print(f)
        return

    feed = args.feed or f"BSC-PEV-{args.tag.upper()}"
    if not platform.feed_exists(feed):
        raise SystemExit(f"Feed not found: {feed} (base_path={base_path})")

    reader = platform.create_reader(feed)
    field_names = tuple(reader.field_names)
    idx = {name: i for i, name in enumerate(field_names)}
    required = ("event_time", "block_number", "event_type", "reserve0", "reserve1", "price", "token0", "token1")
    missing = [name for name in required if name not in idx]
    if missing:
        raise SystemExit(f"Feed {feed} missing fields: {', '.join(missing)}")

    sync_only = not args.all_events

    print(f"base_path={base_path}")
    print(f"feed={feed}")
    print("mode=sync-only" if sync_only else "mode=all-events")
    print("press Ctrl+C to stop")

    if args.last > 0:
        latest = reader.latest(seconds=max(1.0, float(args.latest_seconds)))
        if latest:
            _print_rows(latest[-args.last :], idx, sync_only=sync_only)
        else:
            print("(no recent rows in latest window)", flush=True)

    if args.no_follow:
        return

    try:
        for rec in reader.stream(playback=False):
            event_type = _event_type_chr(rec[idx["event_type"]])
            if sync_only and event_type != "S":
                continue
            print(_line(rec, idx), flush=True)
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
