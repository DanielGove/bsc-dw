#!/usr/bin/env python3
"""Console swap stream reader from unified BSC pair-event feeds."""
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


def _hex(v) -> str:
    return _to_bytes(v).hex()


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


def _line(rec: tuple, idx: dict[str, int]) -> str:
    event_time = int(rec[idx["event_time"]])
    block = int(rec[idx["block_number"]])
    price = float(rec[idx["price"]])
    amount0_in = float(rec[idx["amount0_in"]])
    amount0_out = float(rec[idx["amount0_out"]])
    amount1_in = float(rec[idx["amount1_in"]])
    amount1_out = float(rec[idx["amount1_out"]])
    size = max(amount0_in, amount0_out)
    if size <= 0.0:
        size = max(amount1_in, amount1_out)
    side_raw = rec[idx["side"]]
    side_chr = _to_bytes(side_raw)[:1].decode("ascii", "ignore") if side_raw else "?"
    side = {"B": "BUY ", "S": "SELL"}.get(side_chr, side_chr or "?")
    token0 = _decode_fixed_ascii(rec[idx["token0"]])
    token1 = _decode_fixed_ascii(rec[idx["token1"]])
    tx = _hex(rec[idx["tx_hash"]])[:12]
    return (
        f"{_fmt_event_time(event_time)}Z  "
        f"blk={block:<10d}  "
        f"{token0}/{token1:<10}  "
        f"{side}  size={size:>12.6f}  price={price:>14.8f}  tx={tx}"
    )


def _print_rows(rows: Iterable[tuple], idx: dict[str, int]) -> None:
    for rec in rows:
        if _to_bytes(rec[idx["event_type"]])[:1] != b"W":
            continue
        print(_line(rec, idx), flush=True)


def main() -> None:
    ap = argparse.ArgumentParser(description="Stream swap events from unified BSC pair-event feeds")
    ap.add_argument("--base-path", default="data/bsc-main", help="Deepwater base path")
    ap.add_argument("--tag", default="PCS_V2_WBNB_USDT", help="Pair tag, used if --feed not set")
    ap.add_argument("--feed", default="", help="Full feed name (overrides --tag)")
    ap.add_argument("--list", action="store_true", help="List available swap feeds and exit")
    ap.add_argument("--last", type=int, default=5, help="Print last N rows before live streaming")
    ap.add_argument("--latest-seconds", type=float, default=600.0, help="Window used to fetch --last rows")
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
    required = (
        "event_time",
        "block_number",
        "event_type",
        "price",
        "side",
        "token0",
        "token1",
        "tx_hash",
        "amount0_in",
        "amount1_in",
        "amount0_out",
        "amount1_out",
    )
    missing = [name for name in required if name not in idx]
    if missing:
        raise SystemExit(f"Feed {feed} missing fields: {', '.join(missing)}")

    print(f"base_path={base_path}")
    print(f"feed={feed}")
    print("press Ctrl+C to stop")

    if args.last > 0:
        latest = reader.latest(seconds=max(1.0, float(args.latest_seconds)))
        if latest:
            _print_rows(latest[-args.last :], idx)
        else:
            print("(no recent rows in latest window)", flush=True)

    if args.no_follow:
        return

    try:
        for rec in reader.stream(playback=False):
            if _to_bytes(rec[idx["event_type"]])[:1] != b"W":
                continue
            print(_line(rec, idx), flush=True)
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
