#!/usr/bin/env python3
"""Control socket client for state_daemon."""
import argparse
import socket
from pathlib import Path


def send(cmd: str, sock_path: str) -> str:
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    s.connect(sock_path)
    s.sendall((cmd + "\n").encode("ascii"))
    resp = s.recv(1024).decode("ascii", "ignore").strip()
    s.close()
    return resp


def main() -> None:
    script_dir = Path(__file__).resolve().parent
    default_sock = script_dir / "pids" / "state.sock"

    ap = argparse.ArgumentParser(description="State control")
    ap.add_argument("--sock", default=str(default_sock))

    sub = ap.add_subparsers(dest="action", required=True)
    sub.add_parser("list")

    p_add = sub.add_parser("add")
    p_add.add_argument("tag")

    p_rm = sub.add_parser("remove")
    p_rm.add_argument("tag")

    args = ap.parse_args()

    if args.action == "list":
        cmd = "LIST"
    elif args.action == "add":
        cmd = f"ADD {args.tag.upper()}"
    else:
        cmd = f"REMOVE {args.tag.upper()}"

    print(send(cmd, args.sock))


if __name__ == "__main__":
    main()
