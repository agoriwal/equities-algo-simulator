# Equities Algorithmic Trading & Smart Order Router (SOR) Simulator

A high-performance, deterministic **C++20 electronic equities trading gateway and Smart Order Router (SOR)** built with **QuickFIX 4.4**, **Kafka (KRaft)**, **Redis**, **PostgreSQL**, **Prometheus**, and **Grafana**, paired with Python `asyncio` exchange simulators, open-loop latency gates, deterministic order-flow replay, and a 6-job sanitizer-backed CI/CD pipeline.

---

## 1. Architecture & Event Pipeline

The system strictly separates the **zero-I/O C++20 matching and routing hot path** from downstream persistence and telemetry:

```mermaid
flowchart LR
    subgraph Clients["Buy-Side FIX 4.4 Initiators"]
        C1["ALGO_CLIENT1..4\n(sims/loadgen.py, replay.py)"]
    end

    subgraph HotPath["C++20 Gateway & Core Engine (Zero Disk/Network I/O)"]
        GW["QuickFIX 4.4 Acceptor\n(:5001, TCP_NODELAY)"]
        ENG["OrderEngine\n• Fixed-point 1e-6 math\n• Pre-trade risk & circuit breaker\n• Kill switch & 1s rate throttle\n• Multi-venue SOR slicing"]
        PROM["Prometheus Exposer\n(:9100/metrics)"]
    end

    subgraph Venues["Simulated Execution Venues"]
        V1["VENUE1..4\n(sims/venue.py)"]
    end

    subgraph AsyncBus["Off-Hot-Path Bounded Queue (65,536 slots)"]
        DISP["EventDispatcher\n(std::thread worker)"]
        KAFKA["Apache Kafka\n(equity.order.events)"]
        REDIS["Redis State Store\n(order:{id} + 1h TTL)"]
        PG["PostgreSQL Audit\n(Idempotent Batch Writer)"]
        GRAF["Grafana Command Center\n(:3000)"]
    end

    C1 <-->|"35=D, 35=F / 35=8"| GW
    GW <--> ENG
    GW --> PROM
    GW <-->|"Child Slices 35=D / Fills 35=8"| V1
    ENG -.->|"Non-blocking enqueue"| DISP
    DISP --> KAFKA
    DISP --> REDIS
    KAFKA --> PG
    PROM --> GRAF
```

---

## 2. Live Observability Command Center

Auto-provisioned **Grafana** dashboard (`deploy/grafana/dashboards/algo-overview.json`) scraping `:9100/metrics` every 2 seconds:

### Real-Time KPIs, Throughput & Smart Order Router Allocation

![Grafana KPIs and Throughput](docs/grafana-kpis-throughput.png)

### FIX 4.4 Latency Percentiles (`p50` / `p95` / `p99`), Rejects & Queue Health

![Grafana Latency and Pipeline Health](docs/grafana-latency-health.png)

---

## 3. Order Lifecycle & Pre-Trade Operational Controls

```mermaid
stateDiagram-v2
    [*] --> New : submit_order() passes risk & venue checks
    [*] --> Rejected : TradingHalted / ThrottleExceeded / PriceBandBreached / InvalidTickSize
    New --> PartiallyFilled : on_venue_fill() (cum_qty < order_qty)
    New --> Filled : on_venue_fill() (cum_qty == order_qty)
    PartiallyFilled --> PartiallyFilled : on_venue_fill()
    PartiallyFilled --> Filled : on_venue_fill() (leaves_qty == 0)
    New --> Canceled : cancel_order()
    PartiallyFilled --> Canceled : cancel_order()
    New --> Expired : sweep_expired()
    PartiallyFilled --> Expired : sweep_expired()
```

### Built-In Risk & Operational Controls

* **Fixed-Point Arithmetic (`1e-6`):** Prices and share quantities use exact `int64_t` scaling (`kPriceScale = 1,000,000`), eliminating floating-point rounding drift.
* **Operational Kill Switch (`set_trading_enabled`):** Immediately halts new order entry (`TradingHalted`) while allowing in-flight cancellations and venue fills to close open risk.
* **Sliding-Window Order Throttle:** Enforces `max_orders_per_sec` over a 1-second nanosecond window (`ThrottleExceeded`).
* **Market-Data Price-Band Circuit Breaker:** Rejects limit orders deviating beyond `max_price_deviation_bps` from the symbol's reference market price (`PriceBandBreached`).
* **Pre-Trade Validation:** Enforces positive whole-share quantities, penny tick increments (`$0.01`), max order size, and max notional exposure.

---

## 4. FIX 4.4 Message & Tag Reference

| Message Type | `MsgType (35)` | Direction | Key Tags Processed |
| :--- | :--- | :--- | :--- |
| **NewOrderSingle** | `D` | Client → Gateway → Venue | `11` (ClOrdID), `55` (Symbol), `54` (Side), `38` (OrderQty), `40` (OrdType), `44` (Price), `59` (TimeInForce) |
| **ExecutionReport** | `8` | Venue → Gateway → Client | `37` (OrderID), `11` (ClOrdID), `17` (ExecID), `150` (ExecType), `39` (OrdStatus), `32` (LastQty), `31` (LastPx), `14` (CumQty), `151` (LeavesQty) |
| **OrderCancelRequest** | `F` | Client → Gateway | `41` (OrigClOrdID), `11` (ClOrdID), `55` (Symbol), `54` (Side) |
| **BusinessMessageReject** | `j` | Gateway → Client / Venue | `45` (RefSeqNum), `372` (RefMsgType), `380` (BusinessRejectReason), `58` (Text) |

---

## 5. Performance & Latency Benchmarks

* **Core C++20 Engine (`./build/engine_bench`):** Processes **200,000 full order lifecycles** (parent validation + 4-venue SOR slicing + 4 execution fills + memory cleanup) in-memory at **1,232,180 full lifecycles/sec** (`p50 = 540 ns`, `p90 = 975 ns`, `p99 = 1,323 ns`, `p99.9 = 21,723 ns`).
* **End-to-End FIX 4.4 Over TCP (`sims/loadgen.py`):**
  * **1,001 orders @ 100 orders/sec** across 4 simulated venues (`0.00%` error rate):
    * `order_to_ack`: **p50 = 1.16 ms**, **p99 = 4.74 ms**
    * `order_to_fill`: **p50 = 5.76 ms**, **p99 = 12.32 ms**
  * **2,501 orders @ 100 orders/sec** with full Kafka + Redis + PostgreSQL persistence active (`0.00%` error rate, `0` dead-letter rows).

---

## 6. Quickstart & Verification

### Build & Run C++ Unit Tests

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_TOOLCHAIN_FILE="$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake"
cmake --build build -j
ctest --test-dir build -LE integration --output-on-failure
./build/engine_bench
```

### Start Full Observability & Persistence Stack

```bash
# 1. Start Kafka, Redis, PostgreSQL, Prometheus, and Grafana
docker compose -f deploy/docker-compose.yml up -d

# 2. Validate risk configuration profiles
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python -m sims.config_validator

# 3. Run C++ & PostgreSQL integration tests
EQ_REDIS_HOST=127.0.0.1 EQ_KAFKA_BROKERS=127.0.0.1:9092 ctest --test-dir build -L integration --output-on-failure
EQ_PG_DSN="postgresql://eq:eq_dev_password@127.0.0.1:5432/eq_audit" pytest -v audit/test_audit.py

# 4. Launch live gateway + audit writer + load generator
./build/algo_gateway build/gateway.cfg 127.0.0.1:9092 127.0.0.1:6379 9100 &
python -m audit.audit_writer --brokers 127.0.0.1:9092 --pg-dsn postgresql://eq:eq_dev_password@127.0.0.1:5432/eq_audit &
python -m sims.health_check
python -m sims.loadgen --venues 4 --clients 2 --rate 100 --duration 15
```

Open **Grafana** at `http://127.0.0.1:3000` (default user `admin`; configure `GF_SECURITY_ADMIN_PASSWORD` in `.env`) or scrape raw metrics at `http://127.0.0.1:9100/metrics`.

---

## 7. Linux Production Diagnostic & Triage Runbook

* **Post-Deployment Readiness & Rollback Probe:**

  ```bash
  python -m sims.health_check --fix-port 5001 --metrics-url http://127.0.0.1:9100/metrics

  ```

* **Wire-Level FIX Packet Capture (`tcpdump`):**

  ```bash
  sudo tcpdump -i lo -nn -s 0 -A 'tcp port 5001'
  ```

* **CPU Cache & Branch Profiling (`perf`):**

  ```bash
  perf stat -e cycles,instructions,cache-references,cache-misses,branches,branch-misses ./build/engine_bench
  ```

* **Crash / Core-Dump Backtrace (`gdb`):**

  ```bash
  gdb -batch -ex "bt full" ./build/algo_gateway core
  ```

* **Key Prometheus Triage Queries:**
  * Queue saturation: `algo_dispatcher_dropped_events_total > 0`
  * Venue disconnect: `algo_venues_online < 4`
  * Tail latency spike: `histogram_quantile(0.99, sum by (le) (rate(algo_message_processing_seconds_bucket{msg_type="D"}[1m]))) > 0.010`
