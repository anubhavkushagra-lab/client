/*
 * load_client.cpp  -  Synchronous benchmark client with Dynamic Node Discovery
 *
 * Usage:  ./load_client <THREADS> <SECONDS> <BOOTSTRAP_IP:PORT> [PAYLOAD_BYTES]
 *
 * HOW DISCOVERY WORKS:
 *   1. Connect to any single bootstrap node (the one you know)
 *   2. Call GetLiveNodes() → get back list of ALL live endpoints
 *   3. Build gRPC stubs from that dynamic list (no hardcoded port loops!)
 *   4. A background thread refreshes the topology every 30 seconds
 */
#include "kv.grpc.pb.h"

#include <atomic>
#include <chrono>
#include <fstream>
#include <grpcpp/grpcpp.h>
#include <iostream>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>
#include <iomanip>

// Helper to read certificate files
std::string ReadFile(const std::string &path) {
  std::ifstream t(path);
  if (!t.is_open()) return "";
  return std::string((std::istreambuf_iterator<char>(t)),
                     std::istreambuf_iterator<char>());
}

// Build gRPC channel credentials (TLS if ca.crt exists, insecure otherwise)
std::shared_ptr<grpc::ChannelCredentials> MakeCreds(const std::string &ca_cert,
                                                     const std::string &override_name) {
  if (ca_cert.empty()) return grpc::InsecureChannelCredentials();
  grpc::SslCredentialsOptions ssl_opts;
  ssl_opts.pem_root_certs = ca_cert;
  return grpc::SslCredentials(ssl_opts);
}

// ── DynamicCluster: wraps all node stubs and refreshes topology ───────────────
struct DynamicCluster {
  std::string ca_cert;
  std::string ssl_override;  // e.g. "kv-server"
  std::string jwt;           // injected after login

  mutable std::mutex mu;
  std::vector<std::string> endpoints;                           // "IP:PORT"
  std::vector<std::unique_ptr<kv::KVService::Stub>> stubs;
  std::vector<std::unique_ptr<std::atomic<long>>> node_ok;      // Per-node success
  std::vector<std::unique_ptr<std::atomic<long>>> node_fail;    // Per-node fail
  static constexpr int CHANNELS_PER_ENDPOINT = 4;

  // Call once to bootstrap: logs in and discovers all live nodes
  bool init(const std::string &bootstrap, const std::string &api_key,
            const std::string &client_id) {
    auto creds = MakeCreds(ca_cert, ssl_override);

    // 1. Login to bootstrap node
    grpc::ChannelArguments args;
    if (!ssl_override.empty()) args.SetSslTargetNameOverride(ssl_override);
    auto boot_ch = grpc::CreateCustomChannel(bootstrap, creds, args);
    auto login_stub = kv::KVService::NewStub(boot_ch);

    {
      grpc::ClientContext ctx;
      kv::LoginRequest req;
      kv::LoginResponse resp;
      req.set_api_key(api_key);
      req.set_client_id(client_id);
      auto st = login_stub->Login(&ctx, req, &resp);
      if (!st.ok() || resp.jwt_token().empty()) {
        std::cerr << "Login failed: " << st.error_message() << "\n";
        return false;
      }
      jwt = resp.jwt_token();
      std::cout << "Login OK. Discovering live cluster nodes...\n";
    }

    // 2. GetLiveNodes from bootstrap
    {
      grpc::ClientContext ctx;
      kv::Empty empty;
      kv::NodeList node_list;
      auto st = login_stub->GetLiveNodes(&ctx, empty, &node_list);
      if (!st.ok() || node_list.endpoints_size() == 0) {
        // Fallback: just use bootstrap node alone
        std::cerr << "[WARN] GetLiveNodes failed (" << st.error_message()
                  << "), using bootstrap node only.\n";
        rebuildStubs({bootstrap});
      } else {
        std::vector<std::string> eps(node_list.endpoints().begin(),
                                      node_list.endpoints().end());
        std::cout << "Discovered " << eps.size() << " nodes: ";
        for (auto &e : eps) std::cout << e << " ";
        std::cout << "\n";
        rebuildStubs(eps);
      }
    }
    return true;
  }

  void rebuildStubs(const std::vector<std::string> &eps) {
    auto creds = MakeCreds(ca_cert, ssl_override);
    std::lock_guard<std::mutex> lk(mu);
    endpoints = eps;
    stubs.clear();
    node_ok.clear();
    node_fail.clear();
    for (auto &ep : eps) {
      node_ok.push_back(std::make_unique<std::atomic<long>>(0));
      node_fail.push_back(std::make_unique<std::atomic<long>>(0));
      for (int c = 0; c < CHANNELS_PER_ENDPOINT; ++c) {
        grpc::ChannelArguments args;
        args.SetMaxReceiveMessageSize(-1);
        args.SetMaxSendMessageSize(-1);
        args.SetInt(GRPC_ARG_USE_LOCAL_SUBCHANNEL_POOL, 1);
        if (!ssl_override.empty()) args.SetSslTargetNameOverride(ssl_override);
        auto ch = grpc::CreateCustomChannel(ep, creds, args);
        stubs.push_back(kv::KVService::NewStub(ch));
      }
    }
  }

  // Returns a stub for the given key using consistent hashing
  kv::KVService::Stub* getStub(const std::string &key, int thread_id) const {
    std::lock_guard<std::mutex> lk(mu);
    if (stubs.empty()) return nullptr;
    int n = (int)endpoints.size();
    int ep_idx = (int)(std::hash<std::string>{}(key) % n);
    int stub_idx = ep_idx * CHANNELS_PER_ENDPOINT + (thread_id % CHANNELS_PER_ENDPOINT);
    return stubs[stub_idx].get();
  }
};

int main(int argc, char **argv) {
  if (argc < 4) {
    std::cout << "Usage: ./load_client <THREADS> <SECONDS> <BOOTSTRAP_IP:PORT> [PAYLOAD_BYTES]\n"
              << "  e.g. ./load_client 400 60 192.168.0.84:50063 64\n";
    return 0;
  }

  int threads = std::stoi(argv[1]);
  int target_seconds = std::stoi(argv[2]);
  std::string bootstrap = argv[3];
  int payload_bytes = (argc >= 5) ? std::stoi(argv[4]) : 64;

  // Load TLS cert
  std::string ca_cert = ReadFile("ca.crt");
  if (ca_cert.empty()) ca_cert = ReadFile("certs/ca.crt");
  if (ca_cert.empty()) ca_cert = ReadFile("../ca.crt");
  if (ca_cert.empty()) ca_cert = ReadFile("../certs/ca.crt");

  DynamicCluster cluster;
  cluster.ca_cert = ca_cert;
  cluster.ssl_override = ca_cert.empty() ? "" : "kv-server";

  if (!cluster.init(bootstrap, "initial-pass", "bench")) return 1;

  // Background topology refresh every 30 seconds
  std::atomic<bool> running{true};
  std::thread refresher([&]() {
    while (running.load()) {
      std::this_thread::sleep_for(std::chrono::seconds(30));
      if (!running.load()) break;

      auto creds = MakeCreds(ca_cert, cluster.ssl_override);
      grpc::ChannelArguments args;
      if (!cluster.ssl_override.empty())
        args.SetSslTargetNameOverride(cluster.ssl_override);

      std::string ep0;
      { std::lock_guard<std::mutex> lk(cluster.mu); ep0 = cluster.endpoints[0]; }

      auto ch = grpc::CreateCustomChannel(ep0, creds, args);
      auto stub = kv::KVService::NewStub(ch);
      grpc::ClientContext ctx;
      kv::Empty empty;
      kv::NodeList nl;
      auto st = stub->GetLiveNodes(&ctx, empty, &nl);
      if (st.ok() && nl.endpoints_size() > 0) {
        std::vector<std::string> eps(nl.endpoints().begin(), nl.endpoints().end());
        cluster.rebuildStubs(eps);
        std::cout << "[refresh] Updated cluster: " << eps.size() << " nodes\n";
      }
    }
  });

  // Pre-generate key pool
  const long TOTAL_KEYS = 100000L;
  std::vector<std::string> all_keys(TOTAL_KEYS);
  for (long k = 0; k < TOTAL_KEYS; ++k) {
    char buf[32];
    int len = std::snprintf(buf, sizeof(buf), "shared_k_%ld", k);
    all_keys[k].assign(buf, len);
  }

  std::string value(payload_bytes, 'x');
  std::atomic<long> total_ok{0}, total_fail{0};
  std::atomic<long> total_latency_us{0};
  std::atomic<long> min_latency_us{2000000000L};
  std::atomic<long> max_latency_us{0};

  auto start = std::chrono::steady_clock::now();
  std::vector<std::thread> pool;
  pool.reserve(threads);
  std::cout << "Starting benchmark with " << threads << " threads for "
            << target_seconds << " seconds...\n";

  for (int t = 0; t < threads; ++t) {
    pool.emplace_back([&, t]() {
      long ok = 0, fail = 0, j = 0;
      long thread_total_lat = 0, thread_min_lat = 2000000000L, thread_max_lat = 0;
      unsigned int seed = t;

      while (true) {
        if ((j & 15) == 0) {
          auto now = std::chrono::steady_clock::now();
          if (std::chrono::duration_cast<std::chrono::seconds>(now - start).count() >= target_seconds)
            break;
        }

        long k_idx = rand_r(&seed) % TOTAL_KEYS;
        const std::string &key = all_keys[k_idx];
        auto *stub = cluster.getStub(key, t);
        if (!stub) { ++fail; ++j; continue; }

        grpc::ClientContext ctx;
        ctx.AddMetadata("authorization", cluster.jwt);
        kv::SingleRequest req;
        kv::SingleResponse resp;
        req.set_type(kv::PUT);
        req.set_key(key);
        req.set_value(value);

        auto req_start = std::chrono::steady_clock::now();
        auto st = stub->ExecuteSingle(&ctx, req, &resp);
        auto req_end = std::chrono::steady_clock::now();

        int n = (int)cluster.endpoints.size();
        int ep_idx = (int)(std::hash<std::string>{}(key) % n);

        if (st.ok() && resp.success()) {
          long lat = std::chrono::duration_cast<std::chrono::microseconds>(req_end - req_start).count();
          thread_total_lat += lat;
          if (lat < thread_min_lat) thread_min_lat = lat;
          if (lat > thread_max_lat) thread_max_lat = lat;
          ++ok;
          cluster.node_ok[ep_idx]->fetch_add(1, std::memory_order_relaxed);
        } else { 
          ++fail; 
          cluster.node_fail[ep_idx]->fetch_add(1, std::memory_order_relaxed);
        }
        ++j;
      }
      total_ok.fetch_add(ok, std::memory_order_relaxed);
      total_fail.fetch_add(fail, std::memory_order_relaxed);
      total_latency_us.fetch_add(thread_total_lat, std::memory_order_relaxed);
      long cur_min = min_latency_us.load();
      while (thread_min_lat < cur_min && !min_latency_us.compare_exchange_weak(cur_min, thread_min_lat));
      long cur_max = max_latency_us.load();
      while (thread_max_lat > cur_max && !max_latency_us.compare_exchange_weak(cur_max, thread_max_lat));
    });
  }

  for (auto &th : pool) th.join();
  running = false;
  refresher.join();

  auto end = std::chrono::steady_clock::now();
  double elapsed = std::chrono::duration<double>(end - start).count();
  long ok_count = total_ok.load();
  double rps = (double)ok_count / elapsed;
  double avg_lat = (ok_count > 0) ? (double)total_latency_us.load() / ok_count : 0;

  std::cout << "\n--- Benchmark Results ---\n"
            << "  Bootstrap:    " << bootstrap << "\n"
            << "  Threads:      " << threads << "\n"
            << "  Successful:   " << ok_count << "\n"
            << "  Failed:       " << total_fail.load() << "\n"
            << "  Throughput:   " << (long)rps << " req/s\n"
            << "  Avg Latency:  " << (long)avg_lat << " us\n"
            << "  Min Latency:  " << min_latency_us.load() << " us\n"
            << "  Max Latency:  " << max_latency_us.load() << " us\n"
            << "  Node Breakdown:\n";
  for (size_t i = 0; i < cluster.endpoints.size(); ++i) {
    std::cout << "    [" << i << "] " << cluster.endpoints[i] 
              << " : OK=" << cluster.node_ok[i]->load() 
              << ", FAIL=" << cluster.node_fail[i]->load() << "\n";
  }
  std::cout << "-------------------------\n";
  return 0;
}
