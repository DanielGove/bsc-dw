"""Strategy contracts for BSC backtest harness."""
from dataclasses import dataclass
from typing import Any, Callable, List, Literal, Optional, Protocol


Side = Literal["buy", "sell"]
OrderType = Literal["limit", "market"]
TIF = Literal["GTC", "IOC", "FOK", "PO"]


@dataclass
class OrderIntent:
    side: Side
    price: float
    size: float
    tif: TIF = "IOC"
    order_type: OrderType = "market"
    client_tag: str = ""
    product_id: str = "BSC-SWAP"


@dataclass(frozen=True)
class Subscription:
    feed: str
    base_path: str
    method: str


@dataclass(frozen=True)
class OutputFeed:
    role: Literal["intent"]
    feed: str
    base_path: str
    product_id: Optional[str] = None


class Strategy(Protocol):
    def subscriptions(self) -> List[Subscription]:
        ...

    def outputs(self) -> List[OutputFeed]:
        ...


def resolve_strategy_method(strategy: Any, method: str) -> Callable[[tuple], Any]:
    cb = getattr(strategy, method, None)
    if not callable(cb):
        raise TypeError(f"strategy is missing method '{method}(record)'")
    return cb


def normalize_intents(raw: Any) -> list[OrderIntent]:
    if raw is None:
        return []
    if not isinstance(raw, list):
        raise TypeError(f"callback must return list, got {type(raw).__name__}")

    out: list[OrderIntent] = []
    for item in raw:
        if isinstance(item, OrderIntent):
            out.append(item)
            continue
        if isinstance(item, dict):
            out.append(
                OrderIntent(
                    side=item["side"],
                    price=float(item.get("price", 0.0)),
                    size=float(item.get("size", 0.0)),
                    tif=item.get("tif", "IOC"),
                    order_type=item.get("order_type", "market"),
                    client_tag=item.get("client_tag", ""),
                    product_id=item.get("product_id", "BSC-SWAP"),
                )
            )
            continue
        raise TypeError(f"unsupported intent item type: {type(item).__name__}")

    for intent in out:
        if intent.side not in ("buy", "sell"):
            raise ValueError(f"invalid side {intent.side}")
        if intent.size <= 0:
            raise ValueError("intent size must be > 0")
        if intent.order_type not in ("limit", "market"):
            raise ValueError(f"invalid order_type {intent.order_type}")
    return out
