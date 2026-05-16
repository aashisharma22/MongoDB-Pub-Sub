# MongoDB-Pub-Sub


An asynchronous high-throughput event notification system built using Python, asyncio, and MongoDB. The system detects document state transitions through a MongoDB transition-log polling architecture and delivers realtime notifications to subscribers with isolated backpressure handling and bounded queues.

---

# Architecture

```text
MongoDB
   │
   ▼
Transition Log Poller
   │
   ▼
Central Dispatcher Queue
   │
   ▼
Router Workers
   │
   ▼
Per-Subscriber Queues
   │
   ▼
Subscriber Workers / Consumers
```

---

# Features

- High throughput async event processing
- MongoDB transition-log polling architecture
- Efficient indexed range-scan event detection
- Parallel fan-out delivery pipeline
- Per-subscriber queue isolation
- Batched notification delivery
- Slow consumer backpressure handling
- Configurable benchmarking and stress testing
- In-process metrics and observability
- Graceful shutdown and bounded memory usage

---

# Core Design

## Transition Log Based Event Detection

Instead of relying on MongoDB Change Streams, the system uses a dedicated:

```text
state_transition_log
```

collection to record document state changes.

The poller continuously performs indexed range scans using:

```text
(created_at_ns ASC, _id ASC)
```

to efficiently detect new events without requiring a MongoDB replica set.

---

## Two-Tier Queue Architecture

### Tier 1 — Central Dispatcher Queue
- Shared async queue for incoming events
- Multiple router workers consume concurrently
- Non-blocking publish using `put_nowait()`

### Tier 2 — Per-Subscriber Queues
- Each subscriber gets its own bounded queue
- Slow subscribers only affect themselves
- Prevents global head-of-line blocking

---

## Batch Delivery

Subscriber workers batch events before callback execution using:
- configurable batch size
- configurable batch timeout

This reduces callback overhead while maintaining low latency.

---

# Performance Summary

| Metric | Result |
|---|---|
| Stable Event Throughput | ~4500–5000 events/sec |
| Notification Throughput | 90K–170K notifications/sec |
| Stable Subscriber Scale | 50–100 subscribers |
| Baseline P95 Latency | <100 ms |
| Backpressure Isolation | Verified |
| Notification Loss | Zero under normal load |
| Memory Usage | Bounded and stable |

---

# Benchmark Highlights

## Throughput Scaling
- Poller saturated near ~4800 events/sec
- System degraded gracefully beyond saturation
- No notification drops under normal operating load

## Subscriber Scaling
- Near-linear fan-out scaling up to ~100 subscribers
- CPU saturation became the primary bottleneck at extreme subscriber counts

## Backpressure Isolation
- Slow subscribers were isolated successfully
- Only pathological consumers experienced drops
- Healthy subscribers remained unaffected

---

# Project Structure

```text
high_throughput_event_notifier/
│
├── notifier/
│   ├── benchmark.py
│   ├── config.py
│   ├── dispatcher.py
│   ├── main.py
│   ├── metrics.py
│   ├── mock_clients.py
│   ├── mongo_poller.py
│   ├── models.py
│   ├── seed.py
│   └── subscriptions.py
│
├── tests/
├── performance/
│
├── .env.example
├── .gitignore
├── requirements.txt
└── README.md
```

---

# Setup

## Prerequisites

- Python 3.11+
- MongoDB running locally or remotely

---

## Install Dependencies

```bash
pip install -r requirements.txt
```

---

## Configure Environment

Create a `.env` file from `.env.example`.

Example:

```env
MONGO_URI=mongodb://localhost:27017
MONGO_DB=event_notifier

POLL_INTERVAL_MS=50
POLL_BATCH_SIZE=5000

DISPATCHER_QUEUE_SIZE=50000
ROUTER_WORKERS=4

PER_SUBSCRIBER_QUEUE_SIZE=5000
SUBSCRIBER_BATCH_SIZE=1000
SUBSCRIBER_BATCH_TIMEOUT_MS=2
```

---

# Running the System

## 1. Seed Database

```bash
python -m notifier.seed
```

---

## 2. Start Notifier

```bash
python -m notifier.main
```

---

## 3. Run Benchmark

```bash
python -m notifier.benchmark --rate 5000 --duration 10
```

---

# Slow Client Simulation

Enable artificial slow consumers to validate backpressure isolation.

```env
ENABLE_SLOW_CLIENT=1
SLOW_CLIENT_COUNT=3
SLOW_CLIENT_DELAY_MS=300
```

---

# Metrics Collected

The system tracks:
- event throughput
- notification throughput
- average latency
- P95 latency
- maximum latency
- CPU usage
- memory usage
- notification drops
- per-subscriber drops

---

# Technologies Used

- Python 3.11
- asyncio
- MongoDB
- motor
- pymongo
- python-dotenv
- psutil

---

# Key Characteristics

- Fully asynchronous architecture
- Efficient indexed polling
- Bounded memory growth
- Isolated subscriber backpressure
- Graceful overload handling
- Production-style observability
- Predictable scalability behavior
