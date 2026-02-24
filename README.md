# bsc-dw

Deepwater-native BSC pipeline with profile-driven target discovery.

## What You Get

- Profile-based pair discovery from Pancake V2 factory
- Lossless raw EVM log feeds (`topic0..topic3`, `data_word_0..7`)
- Derived pair-event feeds with decoded `Sync / Swap / Mint / Burn`

## Data Model

Raw feeds:

- `BSC-HEADS`
- `BSC-LOGS-<TAG>`

Derived feeds:

- `BSC-PEV-<TAG>`
  - unified stream across sync/swap/mint/burn

## Configuration (Intuitive Path)

Edit [config/targets.json](config/targets.json):

- `tokens`: symbol -> contract address + decimals
- `groups`: named token buckets (e.g., `majors`, `stables`)
- `profiles`: one or more discovery profiles

Default profile:

- `pancake_v2_majors_stables`
- discovers all live Pancake V2 pairs across `majors ∪ stables`
- subscribes to `sync,swap,mint,burn`

Inspect what will be watched:

```bash
./tools/resolve_targets.py
```

## Setup

```bash
./setup_env
```

## Run

```bash
WS_ORIGIN=http://localhost ./feeds/run
```

If your node does not enforce websocket origin checks, `WS_ORIGIN` can be omitted.

Stop:

```bash
./feeds/stop
```

## Runtime Controls

Ingest daemon:

```bash
./feeds/ingest_ctl.py list
./feeds/ingest_ctl.py addlog MYPAIR 0xPAIRADDRESS *
./feeds/ingest_ctl.py removelog MYPAIR
```

State daemon:

```bash
./feeds/state_ctl.py list
./feeds/state_ctl.py add PCS_V2_WBNB_USDT
./feeds/state_ctl.py remove PCS_V2_WBNB_USDT
```

Console swap reader:

```bash
./tools/stream_swaps --tag PCS_V2_WBNB_USDT --last 10
```

Optional:

- reads `BSC-PEV-*` and prints only `event_type=W` rows
- `--list` to show all `BSC-PEV-*` feeds
- `--feed BSC-PEV-PCS_V2_ETH_USDT` to target a full feed name
- `--no-follow` to print recent rows and exit

Console liquidity reader:

```bash
./tools/stream_liquidity --tag PCS_V2_WBNB_USDT --last 10
```

Optional:

- default mode is `Sync` rows only (reserve updates)
- `--all-events` to include swap/mint/burn rows
- `--feed BSC-PEV-PCS_V2_ETH_USDT` to target a full feed name

## Env Vars

`feeds/run` supports:

- `WS_URL` default `ws://127.0.0.1:8546`
- `WS_ORIGIN` optional websocket origin
- `RPC_HTTP_URL` default `http://127.0.0.1:8545`
- `BASE_PATH` default `data/bsc-main`
- `TARGETS_CONFIG` default `config/targets.json`
- `TARGETS_PROFILE` default `pancake_v2_majors_stables`
- `LOG_FILTERS` optional manual `TAG:ADDRESS:TOPIC0,...` overrides
- `STATE_TAGS` optional comma-separated subset for state daemon

## Backtest

```bash
./tools/run_backtest engine
./tools/run_backtest determinism
./tools/run_backtest all
```
