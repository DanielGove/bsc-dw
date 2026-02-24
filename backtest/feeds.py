"""Deepwater schemas for backtest intent/execution feeds."""
from deepwater.platform import Platform


INTENT_FIELDS = (
    ("event_time", "uint64"),
    ("processed_time", "uint64"),
    ("product_id", "bytes16"),
    ("side", "char"),
    ("type", "char"),
    ("price", "float64"),
    ("size", "float64"),
    ("tif", "bytes8"),
    ("client_tag", "bytes8"),
)

EXECUTION_FIELDS = (
    ("event_time", "uint64"),
    ("processed_time", "uint64"),
    ("event_id", "bytes16"),
    ("strategy_id", "bytes16"),
    ("run_id", "bytes16"),
    ("status", "bytes16"),
    ("side", "char"),
    ("fill_price", "float64"),
    ("fill_size", "float64"),
    ("fee", "float64"),
)


def _create_or_reuse(plat: Platform, spec: dict) -> None:
    try:
        plat.create_feed(spec)
    except RuntimeError as exc:
        msg = str(exc).lower()
        if "exists" in msg or "locked" in msg:
            return
        raise


def intent_feed_name(strategy_name: str) -> str:
    return f"STRAT-INTENT-{strategy_name.upper()}"


def execution_feed_name(strategy_name: str) -> str:
    return f"STRAT-EXEC-{strategy_name.upper()}"


def ensure_intent_feed_named(plat: Platform, feed_name: str) -> str:
    spec = {
        "feed_name": feed_name,
        "mode": "UF",
        "fields": [{"name": n, "type": t} for n, t in INTENT_FIELDS],
        "clock_level": 2,
        "persist": True,
    }
    _create_or_reuse(plat, spec)
    return feed_name


def ensure_execution_feed_named(plat: Platform, feed_name: str) -> str:
    spec = {
        "feed_name": feed_name,
        "mode": "UF",
        "fields": [{"name": n, "type": t} for n, t in EXECUTION_FIELDS],
        "clock_level": 2,
        "persist": True,
    }
    _create_or_reuse(plat, spec)
    return feed_name


def get_intent_writer_named(plat: Platform, feed_name: str):
    return plat.create_writer(ensure_intent_feed_named(plat, feed_name))


def get_execution_writer_named(plat: Platform, feed_name: str):
    return plat.create_writer(ensure_execution_feed_named(plat, feed_name))
