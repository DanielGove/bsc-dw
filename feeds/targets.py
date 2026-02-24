"""Target profile resolution for BSC DEX feeds."""
import json
import re
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional


EVENT_TOPIC_HEX: Dict[str, str] = {
    "sync": "1c411e9a96e071241c2f21f7726b17ae89e3cab4c78be50e062b03a9fffbbad1",
    "swap": "d78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822",
    "mint": "4c209b5fc8ad50758f13e2e1088ba56a560dff690a1c6fef26394f4c03821c4f",
    "burn": "dccd412f0b1252819cb1fd330b93224ca42612892bb3f4f789976e6d81936496",
}


GET_PAIR_SELECTOR = "0xe6a43905"
TOKEN0_SELECTOR = "0x0dfe1681"
TOKEN1_SELECTOR = "0xd21220a7"
DECIMALS_SELECTOR = "0x313ce567"


@dataclass(frozen=True)
class TokenDef:
    symbol: str
    address: str
    decimals: int


@dataclass(frozen=True)
class PairTarget:
    tag: str
    source: str
    pair_address: str
    token0_symbol: str
    token1_symbol: str
    token0_address: str
    token1_address: str
    token0_decimals: int
    token1_decimals: int
    events: tuple[str, ...]


def _json_rpc(url: str, method: str, params: list[Any], rpc_id: int = 1) -> Any:
    payload = {
        "jsonrpc": "2.0",
        "id": rpc_id,
        "method": method,
        "params": params,
    }
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=10.0) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except urllib.error.URLError as exc:
        raise RuntimeError(f"RPC error calling {method}: {exc}") from exc
    if "error" in data:
        raise RuntimeError(f"RPC {method} error: {data['error']}")
    return data.get("result")


def _normalize_address(value: str) -> str:
    raw = (value or "").strip().lower()
    if not raw.startswith("0x"):
        raw = f"0x{raw}"
    if len(raw) != 42 or not re.fullmatch(r"0x[0-9a-f]{40}", raw):
        raise ValueError(f"invalid address: {value}")
    return raw


def _address_arg(addr: str) -> str:
    return addr[2:].rjust(64, "0")


def _eth_call(url: str, to: str, data: str) -> str:
    out = _json_rpc(url, "eth_call", [{"to": to, "data": data}, "latest"])
    if not isinstance(out, str):
        return "0x"
    return out


def _word_int(hex_word: str) -> int:
    raw = (hex_word or "0x0").replace("0x", "")
    if not raw:
        return 0
    return int(raw, 16)


def _word_address(hex_word: str) -> str:
    raw = (hex_word or "0x").replace("0x", "").rjust(64, "0")
    return _normalize_address(f"0x{raw[-40:]}")


def _factory_get_pair(url: str, factory: str, token_a: str, token_b: str) -> str:
    calldata = GET_PAIR_SELECTOR + _address_arg(token_a) + _address_arg(token_b)
    out = _eth_call(url, factory, calldata)
    return _word_address(out)


def _pair_token0(url: str, pair: str) -> str:
    return _word_address(_eth_call(url, pair, TOKEN0_SELECTOR))


def _pair_token1(url: str, pair: str) -> str:
    return _word_address(_eth_call(url, pair, TOKEN1_SELECTOR))


def _token_decimals(url: str, token: str) -> int:
    out = _eth_call(url, token, DECIMALS_SELECTOR)
    val = _word_int(out)
    if val <= 0 or val > 255:
        return 18
    return int(val)


def _pair_key(sym_a: str, sym_b: str) -> str:
    a = sym_a.upper().strip()
    b = sym_b.upper().strip()
    if a <= b:
        return f"{a}-{b}"
    return f"{b}-{a}"


def _sanitize_tag(value: str) -> str:
    return re.sub(r"[^A-Z0-9_]+", "_", value.upper()).strip("_")


def _expand_group_symbols(groups_cfg: Dict[str, list[str]], names: Iterable[str]) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for name in names:
        group = groups_cfg.get(name)
        if group is None:
            raise KeyError(f"group '{name}' not found")
        for symbol in group:
            sym = symbol.upper().strip()
            if sym and sym not in seen:
                out.append(sym)
                seen.add(sym)
    return out


def _normalize_pair_filters(values: Iterable[str]) -> set[str]:
    out: set[str] = set()
    for item in values:
        raw = item.replace("_", "-").upper().strip()
        parts = [x for x in raw.split("-") if x]
        if len(parts) != 2:
            continue
        out.add(_pair_key(parts[0], parts[1]))
    return out


def _parse_tokens(tokens_cfg: Dict[str, Dict[str, Any]]) -> Dict[str, TokenDef]:
    tokens: Dict[str, TokenDef] = {}
    for symbol, meta in tokens_cfg.items():
        sym = symbol.upper().strip()
        tokens[sym] = TokenDef(
            symbol=sym,
            address=_normalize_address(str(meta["address"])),
            decimals=int(meta.get("decimals", 18)),
        )
    return tokens


def load_targets(config_path: str | Path, profile_name: str, rpc_http_url: str) -> Dict[str, PairTarget]:
    path = Path(config_path)
    payload = json.loads(path.read_text(encoding="utf-8"))

    tokens_cfg = payload.get("tokens") or {}
    groups_cfg = payload.get("groups") or {}
    profiles_cfg = payload.get("profiles") or {}

    if profile_name not in profiles_cfg:
        available = ", ".join(sorted(profiles_cfg.keys()))
        raise KeyError(f"profile '{profile_name}' not found (available: {available})")

    tokens = _parse_tokens(tokens_cfg)
    symbol_by_address = {t.address: t.symbol for t in tokens.values()}

    profile = profiles_cfg[profile_name]
    sources = profile.get("sources") or []
    if not sources:
        raise ValueError(f"profile '{profile_name}' has no sources")

    decimals_cache: Dict[str, int] = {tok.address: tok.decimals for tok in tokens.values()}

    def decimals_for(address: str) -> int:
        if address in decimals_cache:
            return decimals_cache[address]
        value = _token_decimals(rpc_http_url, address)
        decimals_cache[address] = value
        return value

    targets: Dict[str, PairTarget] = {}
    used_tags: set[str] = set()

    for src in sources:
        name = _sanitize_tag(str(src.get("name", "SOURCE")))
        kind = str(src.get("kind", "")).lower().strip()
        if kind != "pancake_v2_factory":
            raise ValueError(f"unsupported source kind: {kind}")

        factory = _normalize_address(str(src["factory"]))
        group_names = src.get("groups") or []
        symbols = _expand_group_symbols(groups_cfg, group_names)

        events = tuple(str(ev).lower().strip() for ev in (src.get("events") or ["sync", "swap", "mint", "burn"]))
        for ev in events:
            if ev not in EVENT_TOPIC_HEX:
                raise ValueError(f"unknown event '{ev}' in source '{name}'")

        include_pairs = _normalize_pair_filters(src.get("include_pairs") or [])
        exclude_pairs = _normalize_pair_filters(src.get("exclude_pairs") or [])

        for i in range(len(symbols)):
            sym_a = symbols[i]
            if sym_a not in tokens:
                raise KeyError(f"token '{sym_a}' missing from tokens registry")
            for j in range(i + 1, len(symbols)):
                sym_b = symbols[j]
                if sym_b not in tokens:
                    raise KeyError(f"token '{sym_b}' missing from tokens registry")

                match_key = _pair_key(sym_a, sym_b)
                if include_pairs and match_key not in include_pairs:
                    continue
                if match_key in exclude_pairs:
                    continue

                pair = _factory_get_pair(rpc_http_url, factory, tokens[sym_a].address, tokens[sym_b].address)
                if pair == "0x0000000000000000000000000000000000000000":
                    continue

                token0_addr = _pair_token0(rpc_http_url, pair)
                token1_addr = _pair_token1(rpc_http_url, pair)
                token0_symbol = symbol_by_address.get(token0_addr, sym_a)
                token1_symbol = symbol_by_address.get(token1_addr, sym_b)

                tag_base = _sanitize_tag(f"{name}_{sym_a}_{sym_b}")
                tag = tag_base
                n = 2
                while tag in used_tags:
                    tag = f"{tag_base}_{n}"
                    n += 1

                used_tags.add(tag)
                targets[tag] = PairTarget(
                    tag=tag,
                    source=name,
                    pair_address=pair,
                    token0_symbol=token0_symbol,
                    token1_symbol=token1_symbol,
                    token0_address=token0_addr,
                    token1_address=token1_addr,
                    token0_decimals=decimals_for(token0_addr),
                    token1_decimals=decimals_for(token1_addr),
                    events=events,
                )

    return dict(sorted(targets.items(), key=lambda kv: kv[0]))


def resolve_filter_specs(config_path: str | Path, profile_name: str, rpc_http_url: str) -> list[str]:
    targets = load_targets(config_path, profile_name, rpc_http_url)
    return [f"{t.tag}:{t.pair_address}:*" for t in targets.values()]
