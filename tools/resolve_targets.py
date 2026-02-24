#!/usr/bin/env python3
"""Print resolved pair targets for a config profile."""
import argparse
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
if str(root) not in sys.path:
    sys.path.insert(0, str(root))

from feeds.targets import load_targets


def main() -> None:
    ap = argparse.ArgumentParser(description="Resolve BSC target profile")
    ap.add_argument("--config", default=str(root / "config" / "targets.json"))
    ap.add_argument("--profile", default="pancake_v2_majors_stables")
    ap.add_argument("--rpc-http-url", default="http://127.0.0.1:8545")
    args = ap.parse_args()

    targets = load_targets(args.config, args.profile, args.rpc_http_url)
    print(f"count={len(targets)}")
    for tgt in targets.values():
        events = ",".join(tgt.events)
        print(
            f"{tgt.tag}  pair={tgt.pair_address}  "
            f"token0={tgt.token0_symbol}({tgt.token0_decimals})  "
            f"token1={tgt.token1_symbol}({tgt.token1_decimals})  "
            f"events={events}"
        )


if __name__ == "__main__":
    main()
