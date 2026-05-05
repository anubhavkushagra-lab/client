# kv_production7 Client Package

Pre-built, statically-linked benchmarking clients for the kv_production7
distributed key-value store. No installation needed on destination machine.

## Files
- `load_client`   — Single/Unary RPC client (fault-tolerant, auto-discovers nodes)
- `batchclient`   — Batched RPC client (100 ops/RPC, highest TPS)

## Requirements
- Linux x86-64 (any modern distro)
- No additional libraries required

## Usage

### Single / Unary Client
```
./load_client <THREADS> <SECONDS> <HOST:PORT> [PAYLOAD_BYTES]
```
Example:
```
./load_client 400 30 192.168.0.84:50051 64
```

### Batch Client
```
./batchclient <THREADS> <SECONDS> <HOST:PORT> [PAYLOAD_BYTES]
```
Example:
```
./batchclient 400 30 192.168.0.84:50051 64
```

## Arguments
| Argument      | Description                                          | Default  |
|---------------|------------------------------------------------------|----------|
| THREADS       | Number of parallel worker threads                    | required |
| SECONDS       | Duration of the benchmark run                        | required |
| HOST:PORT     | Bootstrap API node address (e.g. 192.168.0.84:50051) | required |
| PAYLOAD_BYTES | Size in bytes of each value written                  | 64       |

## Features
- **Auto Discovery**: Calls GetLiveNodes() on the bootstrap node to find all API nodes
- **Background Refresh**: Re-discovers live nodes every 30 seconds
- **Fault Detection**: After 3 consecutive RPC failures, a node is marked DEAD and skipped
- **Auto Recovery**: Recovered nodes are automatically re-added on next refresh cycle
- **Latency Reporting**: Shows min/max/avg latency in microseconds

## Output
```
Discovered 8 API nodes.
--- Custom Implementation kv_production7 ---
Mode: single | Threads: 400 | Duration: 10.3s
Total Throughput: 11504 req/s
Avg Latency:      34172 us
Min Latency:      1713 us
Max Latency:      129907 us
```
