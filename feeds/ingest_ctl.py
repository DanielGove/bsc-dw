#!/usr/bin/env python3
"""Control socket client for bsc_ingest_daemon."""
import argparse
import socket
from pathlib import Path


def send(cmd: str, sock_path: str) -> str:
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    s.connect(sock_path)
    s.sendall((cmd + "\n").encode("ascii"))
    resp = s.recv(2048).decode("ascii", "ignore").strip()
    s.close()
    return resp


def main() -> None:
    script_dir = Path(__file__).resolve().parent
    default_sock = script_dir / "pids" / "ingest.sock"

    ap = argparse.ArgumentParser(description="Ingest control")
    ap.add_argument("--sock", default=str(default_sock))

    sub = ap.add_subparsers(dest="action", required=True)
    sub.add_parser("list")

    p_add = sub.add_parser("addlog")
    p_add.add_argument("tag")
    p_add.add_argument("address", help="Contract address or *")
    p_add.add_argument("topic0", help="Topic0 or *")

    p_rm = sub.add_parser("removelog")
    p_rm.add_argument("tag")

    args = ap.parse_args()

    if args.action == "list":
        cmd = "LIST"
    elif args.action == "addlog":
        cmd = f"ADDLOG {args.tag.upper()} {args.address} {args.topic0}"
    else:
        cmd = f"REMOVELOG {args.tag.upper()}"

    print(send(cmd, args.sock))


if __name__ == "__main__":
    main()
