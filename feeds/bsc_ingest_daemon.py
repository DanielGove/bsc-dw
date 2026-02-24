#!/usr/bin/env python3
"""Local BSC websocket ingest daemon with profile-driven targets."""
import argparse
import logging
import signal
import socket
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Optional

import orjson
from websocket import create_connection, WebSocketConnectionClosedException, WebSocketTimeoutException

from deepwater.platform import Platform

from feeds.schemas import ensure_heads_feed, ensure_logs_feed
from feeds.targets import load_targets


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("bsc.ingest")


_ZERO_WORD = b"\0" * 32
_HEADS_REQ_KEY = "__HEADS__"


def _now_us() -> int:
    return time.time_ns() // 1_000


def _hex_to_int(raw: Optional[str]) -> int:
    if not raw:
        return 0
    try:
        return int(raw, 16)
    except Exception:
        return 0


def _hex_to_word32(raw: Optional[str]) -> bytes:
    hexval = (raw or "").replace("0x", "").lower()
    if not hexval:
        return _ZERO_WORD
    if len(hexval) > 64:
        hexval = hexval[-64:]
    return bytes.fromhex(hexval.rjust(64, "0"))


def _address_to_word32(raw: Optional[str]) -> bytes:
    hexval = (raw or "").replace("0x", "").lower()
    if not hexval:
        return _ZERO_WORD
    if len(hexval) > 40:
        hexval = hexval[-40:]
    return bytes.fromhex(hexval.rjust(64, "0"))


def _data_words(data_hex: Optional[str], max_words: int = 8) -> tuple[int, list[bytes]]:
    hex_data = (data_hex or "").replace("0x", "").lower()
    if not hex_data:
        return 0, [_ZERO_WORD for _ in range(max_words)]

    if len(hex_data) % 64 != 0:
        # Preserve alignment by right-padding incomplete trailing word.
        hex_data = hex_data.ljust(((len(hex_data) + 63) // 64) * 64, "0")

    total_words = len(hex_data) // 64
    n_words = min(total_words, max_words)
    words = [bytes.fromhex(hex_data[i * 64 : (i + 1) * 64]) for i in range(n_words)]
    while len(words) < max_words:
        words.append(_ZERO_WORD)
    return n_words, words


@dataclass
class LogFilter:
    tag: str
    address: Optional[str] = None
    topic0: Optional[str] = None
    sub_id: Optional[str] = None


class BSCIngestDaemon:
    def __init__(
        self,
        ws_url: str,
        base_path: str,
        control_sock: str,
        filters: Dict[str, LogFilter],
        ws_origin: Optional[str],
    ):
        self.ws_url = ws_url
        self.base_path = base_path
        self.control_sock = control_sock
        self.ws_origin = ws_origin

        self.platform = Platform(base_path=self.base_path)
        self.heads_writer = self.platform.create_writer(ensure_heads_feed(self.platform))
        self.log_writers: Dict[str, object] = {}
        self.filters = filters

        self._lock = threading.RLock()
        self._ws = None
        self._rpc_id = 0
        self._heads_sub_id: Optional[str] = None
        self._running = False
        self._pending_subscriptions: Dict[int, str] = {}
        self._block_event_us: Dict[int, int] = {}

        self._ws_thread: Optional[threading.Thread] = None
        self._ctl_thread: Optional[threading.Thread] = None

    def start(self) -> None:
        self._running = True
        self._ctl_thread = threading.Thread(target=self._control_loop, daemon=True, name="ingest-ctl")
        self._ctl_thread.start()

        self._ws_thread = threading.Thread(target=self._ws_loop, daemon=True, name="ingest-ws")
        self._ws_thread.start()

        log.info("ingest started ws_url=%s base_path=%s filters=%d", self.ws_url, self.base_path, len(self.filters))
        while self._running:
            time.sleep(0.5)

    def stop(self) -> None:
        if not self._running:
            return
        self._running = False

        with self._lock:
            try:
                if self._ws is not None:
                    self._ws.close()
            except Exception:
                pass
            self._ws = None

        if self._ctl_thread and self._ctl_thread.is_alive():
            self._ctl_thread.join(timeout=1.0)
        if self._ws_thread and self._ws_thread.is_alive():
            self._ws_thread.join(timeout=2.0)

        for writer in self.log_writers.values():
            try:
                writer.close()
            except Exception:
                pass
        try:
            self.heads_writer.close()
        except Exception:
            pass
        try:
            self.platform.close()
        except Exception:
            pass

        log.info("ingest stopped")

    def _next_rpc_id(self) -> int:
        with self._lock:
            self._rpc_id += 1
            return self._rpc_id

    def _ws_send(self, payload: dict) -> None:
        raw = orjson.dumps(payload)
        with self._lock:
            if self._ws is None:
                return
            self._ws.send(raw)

    def _rpc(self, method: str, params: list, pending_key: Optional[str] = None) -> int:
        rid = self._next_rpc_id()
        with self._lock:
            if pending_key is not None:
                self._pending_subscriptions[rid] = pending_key
        self._ws_send({"jsonrpc": "2.0", "id": rid, "method": method, "params": params})
        return rid

    def _ensure_log_writer(self, tag: str):
        if tag in self.log_writers:
            return self.log_writers[tag]
        feed = ensure_logs_feed(self.platform, tag)
        writer = self.platform.create_writer(feed)
        self.log_writers[tag] = writer
        return writer

    def _subscribe_heads(self) -> None:
        self._rpc("eth_subscribe", ["newHeads"], pending_key=_HEADS_REQ_KEY)

    def _subscribe_filter(self, flt: LogFilter) -> None:
        params = {}
        if flt.address:
            params["address"] = flt.address
        if flt.topic0:
            params["topics"] = [flt.topic0]
        self._ensure_log_writer(flt.tag)
        self._rpc("eth_subscribe", ["logs", params], pending_key=flt.tag)

    def _unsubscribe(self, sub_id: str) -> None:
        self._rpc("eth_unsubscribe", [sub_id])

    def _clear_subscriptions(self) -> None:
        with self._lock:
            self._heads_sub_id = None
            self._pending_subscriptions.clear()
            for flt in self.filters.values():
                flt.sub_id = None

    def _remember_block_time(self, block_number: int, event_us: int) -> None:
        if block_number <= 0:
            return
        self._block_event_us[block_number] = event_us
        if len(self._block_event_us) > 8192:
            self._block_event_us.pop(next(iter(self._block_event_us)))

    def _ws_loop(self) -> None:
        delay = 0.5
        while self._running:
            try:
                conn_kwargs = {
                    "timeout": 5,
                    "enable_multithread": True,
                }
                if self.ws_origin:
                    conn_kwargs["origin"] = self.ws_origin
                else:
                    conn_kwargs["suppress_origin"] = True

                ws = create_connection(self.ws_url, **conn_kwargs)
                ws.settimeout(1.0)
                with self._lock:
                    self._ws = ws
                self._clear_subscriptions()

                self._subscribe_heads()
                with self._lock:
                    for flt in self.filters.values():
                        self._subscribe_filter(flt)

                log.info("ws connected: %s", self.ws_url)
                delay = 0.5

                while self._running:
                    try:
                        msg = ws.recv()
                        if not msg:
                            raise WebSocketConnectionClosedException("empty recv")
                    except WebSocketTimeoutException:
                        continue

                    doc = orjson.loads(msg)
                    self._handle_ws_message(doc)

            except Exception as exc:
                log.warning("ws loop error: %s", exc)
                time.sleep(delay)
                delay = min(delay * 2.0, 15.0)
            finally:
                with self._lock:
                    try:
                        if self._ws is not None:
                            self._ws.close()
                    except Exception:
                        pass
                    self._ws = None

    def _handle_ws_message(self, doc: dict) -> None:
        if "id" in doc and "result" in doc and isinstance(doc["result"], str):
            self._register_subscription(doc)
            return

        if doc.get("method") != "eth_subscription":
            return

        params = doc.get("params") or {}
        sub_id = params.get("subscription")
        result = params.get("result") or {}
        if not sub_id:
            return

        if sub_id == self._heads_sub_id:
            self._handle_head(result)
            return

        with self._lock:
            tag = next((f.tag for f in self.filters.values() if f.sub_id == sub_id), None)
        if tag:
            self._handle_log(tag, result)

    def _register_subscription(self, doc: dict) -> None:
        sub_id = doc["result"]
        req_id = int(doc.get("id", 0))

        with self._lock:
            pending = self._pending_subscriptions.pop(req_id, None)

        if pending == _HEADS_REQ_KEY:
            self._heads_sub_id = sub_id
            log.info("subscribed newHeads sub_id=%s", sub_id)
            return

        if pending:
            with self._lock:
                flt = self.filters.get(pending)
                if flt is not None:
                    flt.sub_id = sub_id
                    log.info("subscribed logs tag=%s sub_id=%s", flt.tag, sub_id)
                    return

        with self._lock:
            # Backstop if response ordering drifts.
            unresolved = [flt for flt in self.filters.values() if flt.sub_id is None]
            if unresolved:
                unresolved[0].sub_id = sub_id
                log.info("subscribed logs tag=%s sub_id=%s", unresolved[0].tag, sub_id)

    def _handle_head(self, head: dict) -> None:
        now_us = _now_us()
        block_number = _hex_to_int(head.get("number"))
        ts_sec = _hex_to_int(head.get("timestamp"))
        event_us = ts_sec * 1_000_000 if ts_sec > 0 else now_us

        self._remember_block_time(block_number, event_us)

        self.heads_writer.write_values(
            int(event_us),
            int(now_us),
            int(block_number),
            _hex_to_word32(head.get("hash")),
            _hex_to_word32(head.get("parentHash")),
        )

    def _handle_log(self, tag: str, rec: dict) -> None:
        writer = self._ensure_log_writer(tag)

        now_us = _now_us()
        block_number = _hex_to_int(rec.get("blockNumber"))
        event_us = self._block_event_us.get(block_number, now_us)

        tx_index = _hex_to_int(rec.get("transactionIndex"))
        log_index = _hex_to_int(rec.get("logIndex"))
        removed = b"R" if bool(rec.get("removed")) else b"N"

        topics = rec.get("topics") or []
        topic0 = _hex_to_word32(topics[0]) if len(topics) > 0 else _ZERO_WORD
        topic1 = _hex_to_word32(topics[1]) if len(topics) > 1 else _ZERO_WORD
        topic2 = _hex_to_word32(topics[2]) if len(topics) > 2 else _ZERO_WORD
        topic3 = _hex_to_word32(topics[3]) if len(topics) > 3 else _ZERO_WORD
        n_words, words = _data_words(rec.get("data"), max_words=8)

        writer.write_values(
            int(event_us),
            int(now_us),
            int(block_number),
            int(tx_index),
            int(log_index),
            removed,
            _address_to_word32(rec.get("address")),
            _hex_to_word32(rec.get("transactionHash")),
            topic0,
            topic1,
            topic2,
            topic3,
            int(n_words),
            words[0],
            words[1],
            words[2],
            words[3],
            words[4],
            words[5],
            words[6],
            words[7],
        )

    def _add_log_filter(self, tag: str, address: Optional[str], topic0: Optional[str]) -> None:
        key = tag.upper()
        with self._lock:
            if key in self.filters:
                self.filters[key].address = address
                self.filters[key].topic0 = topic0
            else:
                self.filters[key] = LogFilter(tag=key, address=address, topic0=topic0)
            flt = self.filters[key]

        self._ensure_log_writer(key)
        if self._ws is not None:
            self._subscribe_filter(flt)

    def _remove_log_filter(self, tag: str) -> None:
        key = tag.upper()
        with self._lock:
            flt = self.filters.pop(key, None)
        if flt and flt.sub_id and self._ws is not None:
            self._unsubscribe(flt.sub_id)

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
                        raw = conn.recv(512).decode("ascii", "ignore").strip()
                        if not raw:
                            continue
                        parts = raw.split()
                        cmd = parts[0].upper()

                        if cmd == "ADDLOG" and len(parts) == 4:
                            tag = parts[1].upper()
                            address = None if parts[2] == "*" else parts[2]
                            topic0 = None if parts[3] == "*" else parts[3]
                            self._add_log_filter(tag, address, topic0)
                            conn.sendall(b"OK\n")
                        elif cmd == "REMOVELOG" and len(parts) == 2:
                            self._remove_log_filter(parts[1].upper())
                            conn.sendall(b"OK\n")
                        elif cmd == "LIST":
                            with self._lock:
                                rows = [
                                    f"{flt.tag}:{flt.address or '*'}:{flt.topic0 or '*'}"
                                    for flt in sorted(self.filters.values(), key=lambda x: x.tag)
                                ]
                            conn.sendall(("\n".join(rows) + "\n").encode("ascii"))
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


def _parse_filter(raw: str) -> LogFilter:
    parts = raw.split(":")
    if len(parts) != 3:
        raise ValueError("log filter must be TAG:ADDRESS:TOPIC0")
    tag = parts[0].upper()
    address = None if parts[1] == "*" else parts[1]
    topic0 = None if parts[2] == "*" else parts[2]
    return LogFilter(tag=tag, address=address, topic0=topic0)


def main() -> None:
    ap = argparse.ArgumentParser(description="BSC websocket ingest daemon")
    ap.add_argument("--ws-url", default="ws://127.0.0.1:8546")
    ap.add_argument("--base-path", default="data/bsc-main")
    ap.add_argument("--control-sock", default="feeds/pids/ingest.sock")
    ap.add_argument("--ws-origin", default=None, help="Optional Origin header for websocket handshake")
    ap.add_argument("--rpc-http-url", default="http://127.0.0.1:8545")
    ap.add_argument("--targets-config", default=None)
    ap.add_argument("--targets-profile", default=None)
    ap.add_argument(
        "--log-filter",
        action="append",
        default=[],
        help="TAG:ADDRESS:TOPIC0 (use * as wildcard)",
    )
    args = ap.parse_args()

    filters: Dict[str, LogFilter] = {}

    if args.targets_config and args.targets_profile:
        targets = load_targets(args.targets_config, args.targets_profile, args.rpc_http_url)
        for tgt in targets.values():
            filters[tgt.tag] = LogFilter(tag=tgt.tag, address=tgt.pair_address, topic0=None)
        preview = ", ".join(list(targets.keys())[:8])
        if len(targets) > 8:
            preview += ", ..."
        log.info("loaded %d targets from profile '%s': %s", len(targets), args.targets_profile, preview)

    for raw in args.log_filter:
        flt = _parse_filter(raw)
        filters[flt.tag] = flt

    daemon = BSCIngestDaemon(
        ws_url=args.ws_url,
        base_path=args.base_path,
        control_sock=args.control_sock,
        filters=filters,
        ws_origin=args.ws_origin,
    )

    def _sig_handler(signum, _frame):
        log.info("received signal %s", signum)
        daemon.stop()

    signal.signal(signal.SIGINT, _sig_handler)
    signal.signal(signal.SIGTERM, _sig_handler)

    daemon.start()


if __name__ == "__main__":
    main()
