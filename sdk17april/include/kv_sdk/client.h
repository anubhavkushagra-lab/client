#pragma once

#include <string>
#include <vector>
#include <memory>

namespace kv {

// Configuration for connecting to the KV Store cluster
struct ClientOptions {
    std::string server_ip = "127.0.0.1";
    int start_port = 50063;
    int num_shards = 8;
    int channels_per_shard = 16;
    std::string api_key = "";          // Required: provided by your admin
    
    // Security: Mutual TLS
    std::string ca_cert_path = "certs/ca.crt"; 
    std::string tls_cert_path = ""; // Path to client certificate
    std::string tls_key_path = "";  // Path to client private key
    
    // Security: Zero-Knowledge Encryption
    // Must be exactly 32 bytes for AES-256
    std::string master_encryption_key = ""; 
};

// Represents the result of an operation
struct Result {
    bool success;
    std::string value; // Error message if success == false
};

class KVClientImpl;
class PipelineImpl;

// ── Pipelining (Auto-Batching for High TPS) ──────────────────────────────────
// Functions exactly like redis-py pipeline. 
// Batches operations together and fires them concurrently across all shards 
// when execute() is called.
class Pipeline {
public:
    Pipeline(std::unique_ptr<PipelineImpl> impl);
    ~Pipeline();
    Pipeline(Pipeline&&) noexcept;
    Pipeline& operator=(Pipeline&&) noexcept;

    // Add a PUT request to the pipeline
    void put(const std::string& key, const std::string& value);

    // Add a GET request to the pipeline
    void get(const std::string& key);

    // Add a DELETE request to the pipeline
    void del(const std::string& key);

    // Execute all queued commands and return their results in order
    std::vector<Result> execute();

private:
    std::unique_ptr<PipelineImpl> pimpl_;
};

// ── Main SDK Client ─────────────────────────────────────────────────────────
class KVClient {
public:
    explicit KVClient(const ClientOptions& options = ClientOptions{});
    ~KVClient();

    // Connects to the cluster, performs authentication, and warms up channels
    bool connect();

    // Register a new identity dynamically and get a completely random API key
    std::string register_account(const std::string& client_id);

    // Synchronous single-key operations (Fast Lane)
    Result put(const std::string& key, const std::string& value);
    Result get(const std::string& key);
    Result del(const std::string& key);

    // Create a pipeline for high-throughput batching
    Pipeline pipeline();

private:
    std::unique_ptr<KVClientImpl> pimpl_;
};

} // namespace kv
