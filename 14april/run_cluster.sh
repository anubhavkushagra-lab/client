#!/bin/bash

if [ -z "$1" ]; then
    echo "Usage: ./run_cluster.sh <IP_ADDRESS> [NUM_NODES]"
    echo "Example: ./run_cluster.sh 192.168.0.84 8"
    exit 1
fi

IP=$1
NUM_NODES=${2:-8}
START_PORT=50063

# Clean up old running processes
echo "Cleaning up old nodes..."
killall api_node 2>/dev/null
killall storage_node 2>/dev/null
sleep 1

echo "Starting Storage Node..."
./build/storage_node &
sleep 2 # Give RocksDB time to initialize

# Automatically build the endpoints string
ENDPOINTS=""
for (( i=0; i<NUM_NODES; i++ ))
do
    PORT=$((START_PORT + i))
    if [ $i -gt 0 ]; then
        ENDPOINTS+=","
    fi
    ENDPOINTS+="$IP:$PORT"
done

# Export it automatically so the API nodes pick it up
echo "Exporting endpoints payload: $ENDPOINTS"
export KV_PEER_ENDPOINTS=$ENDPOINTS

echo "Starting $NUM_NODES API nodes..."
for (( i=0; i<NUM_NODES; i++ ))
do
    PORT=$((START_PORT + i))
    ./build/api_node $PORT &
done

echo "---"
echo "Cluster is fully up and running!"
echo "To test throughput, you can run:"
echo "./build/load_client 400 10 $IP:50051 64"
echo "./build/batchclient 400 10 $IP:50051 64"
