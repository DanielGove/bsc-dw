"""Deepwater feed schemas for BSC runtime."""
import json

from deepwater.platform import Platform


def _register_existing_feed(plat: Platform, feed_name: str) -> None:
    fdir = plat.feed_dir(feed_name)
    cfg_path = fdir / "config.json"
    if not cfg_path.exists():
        return

    try:
        cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
    except Exception:
        return

    lifecycle = {
        "chunk_size_bytes": int(cfg.get("chunk_size_mb", 64) * 1024 * 1024),
        "retention_hours": int(cfg.get("retention_hours", 0)),
        "persist": bool(cfg.get("persist", True)),
        "index_playback": bool(cfg.get("index_playback", False)),
    }
    clock_level = int(cfg.get("clock_level", 0))

    try:
        plat.registry.register_feed(feed_name, lifecycle, clock_level=clock_level)
    except Exception:
        # If another process/thread registered first, we can ignore.
        pass


def _create_or_reuse(plat: Platform, spec: dict) -> None:
    feed_name = spec["feed_name"]
    if not plat.feed_exists(feed_name):
        # Repair the global registry if feed files exist but metadata is missing.
        _register_existing_feed(plat, feed_name)
    if plat.feed_exists(feed_name):
        return

    try:
        plat.create_feed(spec)
    except FileExistsError:
        _register_existing_feed(plat, feed_name)
        return
    except RuntimeError as exc:
        msg = str(exc).lower()
        if "exists" in msg or "locked" in msg:
            return
        raise


def heads_feed_name() -> str:
    return "BSC-HEADS"


def logs_feed_name(tag: str) -> str:
    return f"BSC-LOGS-{tag.upper()}"


def pair_events_feed_name(tag: str) -> str:
    # Deepwater feed names are capped at 32 bytes in GlobalRegistry.
    return f"BSC-PEV-{tag.upper()}"


def heads_spec() -> dict:
    return {
        "feed_name": heads_feed_name(),
        "mode": "UF",
        "fields": [
            {"name": "event_time", "type": "uint64"},
            {"name": "processed_time", "type": "uint64"},
            {"name": "block_number", "type": "uint64"},
            {"name": "block_hash", "type": "bytes32"},
            {"name": "parent_hash", "type": "bytes32"},
        ],
        "clock_level": 2,
        "persist": True,
    }


def logs_spec(tag: str) -> dict:
    return {
        "feed_name": logs_feed_name(tag),
        "mode": "UF",
        "fields": [
            {"name": "event_time", "type": "uint64"},
            {"name": "processed_time", "type": "uint64"},
            {"name": "block_number", "type": "uint64"},
            {"name": "tx_index", "type": "uint64"},
            {"name": "log_index", "type": "uint64"},
            {"name": "removed", "type": "char"},
            {"name": "address", "type": "bytes32"},
            {"name": "tx_hash", "type": "bytes32"},
            {"name": "topic0", "type": "bytes32"},
            {"name": "topic1", "type": "bytes32"},
            {"name": "topic2", "type": "bytes32"},
            {"name": "topic3", "type": "bytes32"},
            {"name": "data_words", "type": "uint64"},
            {"name": "data_word_0", "type": "bytes32"},
            {"name": "data_word_1", "type": "bytes32"},
            {"name": "data_word_2", "type": "bytes32"},
            {"name": "data_word_3", "type": "bytes32"},
            {"name": "data_word_4", "type": "bytes32"},
            {"name": "data_word_5", "type": "bytes32"},
            {"name": "data_word_6", "type": "bytes32"},
            {"name": "data_word_7", "type": "bytes32"},
        ],
        "clock_level": 2,
        "persist": True,
    }


def pair_events_spec(tag: str) -> dict:
    return {
        "feed_name": pair_events_feed_name(tag),
        "mode": "UF",
        "fields": [
            {"name": "event_time", "type": "uint64"},
            {"name": "processed_time", "type": "uint64"},
            {"name": "block_number", "type": "uint64"},
            {"name": "event_type", "type": "char"},
            {"name": "topic0", "type": "bytes32"},
            {"name": "address", "type": "bytes32"},
            {"name": "tx_hash", "type": "bytes32"},
            {"name": "price", "type": "float64"},
            {"name": "reserve0", "type": "float64"},
            {"name": "reserve1", "type": "float64"},
            {"name": "amount0_in", "type": "float64"},
            {"name": "amount1_in", "type": "float64"},
            {"name": "amount0_out", "type": "float64"},
            {"name": "amount1_out", "type": "float64"},
            {"name": "amount0", "type": "float64"},
            {"name": "amount1", "type": "float64"},
            {"name": "side", "type": "char"},
            {"name": "token0", "type": "bytes16"},
            {"name": "token1", "type": "bytes16"},
        ],
        "clock_level": 2,
        "persist": True,
    }


def ensure_heads_feed(plat: Platform) -> str:
    spec = heads_spec()
    _create_or_reuse(plat, spec)
    return spec["feed_name"]


def ensure_logs_feed(plat: Platform, tag: str) -> str:
    spec = logs_spec(tag)
    _create_or_reuse(plat, spec)
    return spec["feed_name"]

def ensure_pair_events_feed(plat: Platform, tag: str) -> str:
    spec = pair_events_spec(tag)
    _create_or_reuse(plat, spec)
    return spec["feed_name"]
