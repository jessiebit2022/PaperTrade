# PaperTrade Pro

**A fractional stock trading simulator** · By [JessieB](https://jessiebdev.xyz/)

Start with **$100,000 in simulated cash**. Follow six equities, submit a fractional order, watch it fill against displayed liquidity, and see the position and account equity update. The local desk generates prices every two seconds and seeds two hours of synthetic price history on its first run.

**[Trading desk](http://localhost:3100)** · **[Operations dashboard](http://localhost:3101/d/papertrade)** · **[Database schema](infra/init.sql)**

## Run locally

With Docker running, execute from the project directory:

```sh
docker compose up -d --build
docker compose ps
```

Open [the trading desk](http://localhost:3100). Under **Overview**, select an instrument and buy 0.5 shares. Open **Activity** to inspect the executions, then **Portfolio** to view average cost, unrealized P&L, and equity history. Star a symbol to change the watchlist. Under **Alerts**, set a crossing threshold and follow its notification.

| Service | Local address or connection |
| --- | --- |
| Next.js desk | http://localhost:3100 |
| NestJS API | http://localhost:4100/health |
| WebSocket | `ws://localhost:4100/ws` |
| Grafana | http://localhost:3101/d/papertrade |
| PostgreSQL + TimescaleDB, Redis, Kafka | Private Compose network |

Run the engine tests and the local integration test with Node.js 22 or newer:

```sh
npm ci
npm test
node api/smoke.js
docker compose exec redis redis-cli PING
```

The smoke test uses the running desk. It buys and sells **0.125 AAPL**, retries the buy with its original key, cancels a resting limit order, and checks fill history and WebSocket delivery. These simulated orders remain in Activity. Use `docker compose down` to stop the stack and preserve the database volume.

## Architecture

```mermaid
flowchart LR
    UI["Next.js trading desk"] -->|REST via /api| API["NestJS API"]
    API -->|WebSocket subscriptions| UI
    Feed["Synthetic market clock"] --> Engine["Price-time matching engine"]
    API -->|Validate and reserve| Engine
    Engine -->|Commit fills, cash and events| DB[("PostgreSQL + TimescaleDB")]
    API -->|Latest quote cache| Redis[("Redis")]
    DB -->|Committed outbox rows| Publisher["Event publisher"]
    Publisher -->|papertrade.events| Kafka[("Kafka")]
    Grafana["Grafana operations dashboard"] -->|Read-only SQL| DB
```

The single API process serializes market ticks, orders, and cancellations. The engine matches against five replenishing liquidity levels on each side. More aggressive prices execute first, and equal prices retain arrival order. Each execution consumes available size. Unfilled quantities carry into the next tick. Stops activate when the simulated last price reaches their threshold.

Cash, positions, orders, fills and outbound events commit in one database transaction. Clients receive WebSocket updates after commit. The publisher retries pending Kafka events with at-least-once delivery. Consumers can deduplicate by the outbox ID in the Kafka message key. Redis caches the latest quote snapshots for ten seconds. Grafana tracks quote throughput, fill throughput, and pending events.

## Risk and account model

| Rule | Simulator behavior |
| --- | --- |
| Fractional quantity | Up to six decimal places, with a 1,000-share cap per instrument including pending buys |
| Buying power | Open buys reserve funds. Execution checks the actual fill price |
| Selling | Held shares less pending sells determine available quantity |
| Margin | Optional 2× model adds current equity to cash buying power. Disabling margin requires enough cash to cover reservations |
| Performance | Equity equals cash plus marked positions. Total P&L measures change from starting equity |
| Ranking | Leaderboard sorts stored accounts by marked equity. The local installation starts with one shared trading account |

Run one API replica. This local simulator has one shared desk, synthetic liquidity, and a simplified margin model. It has no broker connection, user authentication, liquidation engine, or exchange fees.

## Entity relationship diagram

```mermaid
erDiagram
    USERS ||--o{ ORDERS : submits
    INSTRUMENTS ||--o{ ORDERS : identifies
    ORDERS ||--o{ FILLS : executes
    USERS ||--o{ POSITIONS : holds
    INSTRUMENTS ||--o{ POSITIONS : denominates
    INSTRUMENTS ||--o{ QUOTES : streams
    USERS ||--o{ EQUITY_HISTORY : tracks
    USERS {
        uuid id PK
        text email UK
        numeric cash_balance
        jsonb settings
    }
    INSTRUMENTS {
        text symbol PK
        text name
        numeric tick_size
    }
    ORDERS {
        uuid id PK
        uuid user_id FK
        text symbol FK
        text idempotency_key UK
        numeric qty
        numeric filled_qty
        text status
    }
    FILLS {
        uuid id PK
        uuid order_id FK
        numeric price
        numeric qty
        timestamptz executed_at
    }
    POSITIONS {
        uuid user_id PK,FK
        text symbol PK,FK
        numeric qty
        numeric avg_price
    }
    QUOTES {
        timestamptz time
        text symbol FK
        numeric bid
        numeric ask
        numeric last
    }
    EQUITY_HISTORY {
        timestamptz time
        uuid user_id FK
        numeric equity
    }
```

Quotes use a TimescaleDB hypertable. User settings store watchlists, alerts, and notifications. The outbox holds events awaiting Kafka publication. See the [initialization SQL](infra/init.sql) for column types and constraints.

## API design

REST examples use the API origin `http://localhost:4100`. The frontend proxies the same routes under `/api` on port 3100.

| Method | Route | Purpose |
| --- | --- | --- |
| GET | `/instruments`, `/quotes` | Instrument catalog and latest quotes |
| GET | `/instruments/:symbol/book` | Bid and ask depth with remaining size |
| GET | `/instruments/:symbol/candles?interval=1m&from=…&to=…` | Timestamped OHLC bars. Intervals: 1m, 5m, 15m, 1h. Default range: last two hours |
| GET | `/portfolio`, `/performance`, `/leaderboard` | Account snapshot, recent equity series, ranked accounts |
| GET | `/orders?status=open`, `/fills?from=…&to=…` | Orders and executions. Date filters accept ISO timestamps |
| POST | `/orders` | Submit a MARKET, LIMIT, or STOP order |
| DELETE | `/orders/:id` | Cancel the remaining open quantity |
| GET | `/desk` | Watchlist, alerts, and recent notifications |
| POST | `/watchlist` | Toggle a symbol with `{"symbol":"AAPL"}` |
| POST | `/alerts` | Create a one-shot alert with `{"symbol":"AAPL","direction":"above","price":200}` |
| POST | `/margin` | Set simulated margin with `{"enabled":true}` |

### Place an order

```sh
curl -s http://localhost:4100/orders \
  -H 'Content-Type: application/json' \
  -d '{"symbol":"AAPL","side":"BUY","type":"LIMIT","qty":0.5,"limitPrice":190.00,"idempotencyKey":"desk-example-001"}'
```

A resting order returns HTTP 201 with fields like the following. Marketable orders can already be partially or fully filled when the response arrives.

```json
{"id":"f8d28bf7-51f0-4518-809d-7eb5985bc03a","status":"NEW","symbol":"AAPL","side":"BUY","type":"LIMIT","qty":0.5,"limitPrice":190,"filledQty":0}
```

Use `stopPrice` for STOP orders. Repeating an identical request with the same key returns its existing order. Changing the order parameters under that key returns HTTP 400. Validation and reservation failures return an `error` message.

### Subscribe over WebSocket

Connect to `ws://localhost:4100/ws` and send a subscription. Each subscription replaces the connection’s previous channel set.

```json
{"type":"subscribe","channels":["quotes:AAPL","orders","notifications"]}
```

Example event fields:

```jsonl
{"type":"quote","symbol":"AAPL","bid":190.10,"ask":190.12,"last":190.11}
{"type":"fill","orderId":"f8d28bf7-51f0-4518-809d-7eb5985bc03a","symbol":"AAPL","price":190.00,"qty":0.5}
{"type":"notification","message":"BUY 0.5 AAPL filled"}
```

Quote events include both depth arrays. The orders channel delivers order transitions and fills. After a reconnect, fetch REST snapshots to recover current state.
