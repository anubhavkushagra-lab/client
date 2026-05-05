# KV Distributed SDK (V8)

Standalone SDK for connecting to the Distributed KV store with autodiscovery.

## Build Instructions
Ensure you have `gRPC` and `Protobuf` installed.

```bash
mkdir build && cd build
cmake ..
make -j$(nproc)
```

## Running Examples

### Unary Client (High-Concurrency)
```bash
./unary_client <THREADS> <SECONDS> [SERVER_IP]
```

### Batch Client (ULTRA-High-Throughput)
```bash
./batch_client <THREADS> <SECONDS> [SERVER_IP] [BATCH_SIZE]
```

## Configuration
- **Discovery Port**: 50051 (Control Plane)
- **API Ports**: Automically discovered via the Control Plane.
- **SSL**: Uses `certs/ca.crt` if present.
