#!/usr/bin/env python3
"""Derived state daemon for Pancake V2 pair logs."""
import argparse
import logging
import signal
import socket
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Iterable, Optional

from deepwater.platform import Platform

from feeds.schemas import (
    ensure_pair_events_feed,
    logs_feed_name,
    pair_events_feed_name,
)
from feeds.targets import EVENT_TOPIC_HEX, PairTarget, load_targets


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("bsc.state")


_EVENT_BY_TOPIC = {value: key for key, value in EVENT_TOPIC_HEX.items()}


@dataclass
class PairRuntime:
    reserve0: float = 0.0
    reserve1: float = 0.0


def _fixed_bytes(value: str, size: int) -> bytes:
    return value.encode("ascii", "ignore")[:size].ljust(size, b"\0")


def _as_bytes32(value) -> bytes:
    if isinstance(value, (bytes, bytearray, memoryview)):
        raw = bytes(value)
    elif hasattr(value, "tobytes"):
        raw = value.tobytes()
    else:
        raw = bytes(value)
    if len(raw) < 32:
        raw = raw.rjust(32, b"\0")
    elif len(raw) > 32:
        raw = raw[-32:]
    return raw


def _word_u256(value) -> int:
    return int.from_bytes(_as_bytes32(value), byteorder="big", signed=False)


def _word_hex(value) -> str:
    return _as_bytes32(value).hex()


def _norm(raw: int, decimals: int) -> float:
    if decimals <= 0:
        return float(raw)
    return float(raw) / float(10 ** decimals)


def _first_existing(idx: Dict[str, int], candidates: Iterable[str], default: int = 0) -> int:
    for key in candidates:
        if key in idx:
            return idx[key]
    return default


class StateDaemon:
    def __init__(
        self,
        base_path: str,
        control_sock: str,
        tags: list[str],
        targets: Dict[str, PairTarget],
    ):
        self.base_path = base_path
        self.control_sock = control_sock

        self.platform = Platform(base_path=self.base_path)
        self.targets = {k.upper(): v for k, v in targets.items()}
        if tags:
            initial_tags = [t.upper() for t in tags if t]
        else:
            initial_tags = sorted(self.targets.keys())

        self.tags = initial_tags
        self._running = False
        self._lock = threading.RLock()

        self._stops: Dict[str, threading.Event] = {}
        self._threads: Dict[str, threading.Thread] = {}
        self._ctl_thread: threading.Thread | None = None

    def start(self) -> None:
        self._running = True
        self._ctl_thread = threading.Thread(target=self._control_loop, daemon=True, name="state-ctl")
        self._ctl_thread.start()

        with self._lock:
            initial = list(self.tags)
        self._prepare_output_feeds(initial)
        for tag in initial:
            self._add_tag(tag)

        log.info("state daemon started base_path=%s tags=%d", self.base_path, len(initial))
        while self._running:
            time.sleep(0.5)

    def _prepare_output_feeds(self, tags: list[str]) -> None:
        for tag in tags:
            for _ in range(10):
                try:
                    ensure_pair_events_feed(self.platform, tag)
                    break
                except Exception:
                    time.sleep(0.1)
            else:
                log.warning("failed to prepare output feeds for tag=%s", tag)

    def stop(self) -> None:
        if not self._running:
            return
        self._running = False

        with self._lock:
            items = list(self._stops.items())
        for _, evt in items:
            evt.set()

        with self._lock:
            threads = list(self._threads.values())
        for thread in threads:
            if thread.is_alive():
                thread.join(timeout=1.0)

        if self._ctl_thread and self._ctl_thread.is_alive():
            self._ctl_thread.join(timeout=1.0)

        try:
            self.platform.close()
        except Exception:
            pass

        log.info("state daemon stopped")

    def _meta_for(self, tag: str) -> Optional[PairTarget]:
        return self.targets.get(tag.upper())

    def _run_tag_loop(self, tag: str, stop_evt: threading.Event) -> None:
        src = logs_feed_name(tag)

        while self._running and not stop_evt.is_set():
            try:
                reader = self.platform.create_reader(src)
                break
            except KeyError:
                log.info("waiting for source feed %s", src)
                stop_evt.wait(1.0)
        else:
            return

        events_dst = pair_events_feed_name(tag)

        events_writer = None
        for _ in range(10):
            try:
                events_writer = self.platform.create_writer(events_dst)
                break
            except KeyError:
                time.sleep(0.1)
        if events_writer is None:
            log.warning("failed to open output writer for tag=%s", tag)
            return

        names = tuple(reader.field_names)
        idx = {name: i for i, name in enumerate(names)}
        runtime = PairRuntime()

        meta = self._meta_for(tag)
        token0_symbol = meta.token0_symbol if meta else "TOKEN0"
        token1_symbol = meta.token1_symbol if meta else "TOKEN1"
        token0_decimals = int(meta.token0_decimals) if meta else 18
        token1_decimals = int(meta.token1_decimals) if meta else 18
        enabled_events = set(meta.events) if meta else {"sync", "swap", "mint", "burn"}

        idx_event_time = _first_existing(idx, ("event_time", "snapshot_time", "event_us"), 0)
        idx_proc_time = _first_existing(idx, ("processed_time", "processed_us"), 1)

        log.info("tag loop started tag=%s src=%s events=%s", tag, src, events_dst)

        try:
            for rec in reader.stream(playback=True):
                if stop_evt.is_set() or not self._running:
                    break

                removed_val = rec[idx.get("removed", -1)] if "removed" in idx else b"N"
                removed = removed_val in (b"R", "R")
                if removed:
                    continue

                topic0 = _as_bytes32(rec[idx.get("topic0", 0)])
                topic0_hex = topic0.hex()
                event_name = _EVENT_BY_TOPIC.get(topic0_hex)
                if event_name is None or event_name not in enabled_events:
                    continue

                event_us = int(rec[idx_event_time])
                proc_us = int(rec[idx_proc_time])
                block_number = int(rec[idx.get("block_number", 2)])
                address = _as_bytes32(rec[idx.get("address", 6)])
                tx_hash = _as_bytes32(rec[idx.get("tx_hash", 7)])

                w0 = _word_u256(rec[idx.get("data_word_0", 13)])
                w1 = _word_u256(rec[idx.get("data_word_1", 14)])
                w2 = _word_u256(rec[idx.get("data_word_2", 15)])
                w3 = _word_u256(rec[idx.get("data_word_3", 16)])

                amount0_in = 0.0
                amount1_in = 0.0
                amount0_out = 0.0
                amount1_out = 0.0
                amount0 = 0.0
                amount1 = 0.0
                side = b"N"

                if event_name == "sync":
                    runtime.reserve0 = _norm(w0, token0_decimals)
                    runtime.reserve1 = _norm(w1, token1_decimals)
                    event_type = b"S"
                elif event_name == "swap":
                    amount0_in = _norm(w0, token0_decimals)
                    amount1_in = _norm(w1, token1_decimals)
                    amount0_out = _norm(w2, token0_decimals)
                    amount1_out = _norm(w3, token1_decimals)
                    if amount0_in > 0.0 and amount1_out > 0.0:
                        side = b"S"
                    elif amount1_in > 0.0 and amount0_out > 0.0:
                        side = b"B"
                    event_type = b"W"
                elif event_name == "mint":
                    amount0 = _norm(w0, token0_decimals)
                    amount1 = _norm(w1, token1_decimals)
                    event_type = b"M"
                else:
                    amount0 = _norm(w0, token0_decimals)
                    amount1 = _norm(w1, token1_decimals)
                    event_type = b"B"

                price = (runtime.reserve1 / runtime.reserve0) if runtime.reserve0 > 0.0 else 0.0

                events_writer.write_values(
                    event_us,
                    proc_us,
                    block_number,
                    event_type,
                    topic0,
                    address,
                    tx_hash,
                    float(price),
                    float(runtime.reserve0),
                    float(runtime.reserve1),
                    float(amount0_in),
                    float(amount1_in),
                    float(amount0_out),
                    float(amount1_out),
                    float(amount0),
                    float(amount1),
                    side,
                    _fixed_bytes(token0_symbol, 16),
                    _fixed_bytes(token1_symbol, 16),
                )

        except Exception as exc:
            log.warning("tag loop error tag=%s: %s", tag, exc, exc_info=True)
        finally:
            try:
                events_writer.close()
            except Exception:
                pass
            log.info("tag loop stopped tag=%s", tag)

    def _add_tag(self, tag: str) -> None:
        key = tag.upper()
        with self._lock:
            if key in self._threads:
                return
            if key not in self.tags:
                self.tags.append(key)
            evt = threading.Event()
            th = threading.Thread(target=self._run_tag_loop, args=(key, evt), daemon=True, name=f"state-{key}")
            self._stops[key] = evt
            self._threads[key] = th
            th.start()

    def _remove_tag(self, tag: str) -> None:
        key = tag.upper()
        with self._lock:
            evt = self._stops.pop(key, None)
            th = self._threads.pop(key, None)
            if key in self.tags:
                self.tags.remove(key)
        if evt:
            evt.set()
        if th and th.is_alive():
            th.join(timeout=1.0)

    def _control_loop(self) -> None:
        sock_path = Path(self.control_sock)
        sock_path.parent.mkdir(parents=True, exist_ok=True)
        if sock_path.exists():
            try:
                sock_path.unlink()
            except Exception:
                pass

        srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        srv.bind(str(sock_path))
        srv.listen(1)
        srv.settimeout(1.0)
        log.info("control socket: %s", sock_path)

        try:
            while self._running:
                try:
                    conn, _ = srv.accept()
                except socket.timeout:
                    continue

                with conn:
                    try:
                        raw = conn.recv(256).decode("ascii", "ignore").strip()
                        if not raw:
                            continue
                        parts = raw.split()
                        cmd = parts[0].upper()

                        if cmd == "ADD" and len(parts) == 2:
                            self._add_tag(parts[1])
                            conn.sendall(b"OK\n")
                        elif cmd == "REMOVE" and len(parts) == 2:
                            self._remove_tag(parts[1])
                            conn.sendall(b"OK\n")
                        elif cmd == "LIST":
                            with self._lock:
                                out = "\n".join(sorted(self.tags))
                            conn.sendall((out + "\n").encode("ascii"))
                        else:
                            conn.sendall(b"ERR unknown\n")
                    except Exception as exc:
                        log.warning("control command error: %s", exc)
                        conn.sendall(b"ERR exception\n")
        finally:
            try:
                srv.close()
            except Exception:
                pass
            try:
                sock_path.unlink()
            except Exception:
                pass


def main() -> None:
    ap = argparse.ArgumentParser(description="BSC state daemon")
    ap.add_argument("--base-path", default="data/bsc-main")
    ap.add_argument("--control-sock", default="feeds/pids/state.sock")
    ap.add_argument("--tags", default="", help="Comma-separated tags")
    ap.add_argument("--targets-config", default=None)
    ap.add_argument("--targets-profile", default=None)
    ap.add_argument("--rpc-http-url", default="http://127.0.0.1:8545")
    args = ap.parse_args()

    targets: Dict[str, PairTarget] = {}
    if args.targets_config and args.targets_profile:
        targets = load_targets(args.targets_config, args.targets_profile, args.rpc_http_url)
        log.info("loaded %d targets from profile '%s'", len(targets), args.targets_profile)

    tags = [x.strip().upper() for x in args.tags.split(",") if x.strip()]
    daemon = StateDaemon(
        base_path=args.base_path,
        control_sock=args.control_sock,
        tags=tags,
        targets=targets,
    )

    def _sig_handler(signum, _frame):
        log.info("received signal %s", signum)
        daemon.stop()

    signal.signal(signal.SIGINT, _sig_handler)
    signal.signal(signal.SIGTERM, _sig_handler)

    daemon.start()


if __name__ == "__main__":
    main()
