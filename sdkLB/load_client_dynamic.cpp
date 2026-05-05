/*
 * load_client_dynamic.cpp  -  Dynamic Cluster Benchmark Client
 *
 * This version uses the modern "GetLiveNodes" discovery flow:
 *   1. Connect to any bootstrap node (e.g. 192.168.0.84:50063)
 *   2. Discover all live shards dynamically
 *   3. Build a high-performance subchannel pool (Consistent Hashing)
 *   4. Background refresh every 10s (interruptible for fail-fast)
 *
 * Usage:  ./load_client_dynamic <THREADS> <SECONDS> <BOOTSTRAP_IP:PORT> [PAYLOAD_BYTES] [API_KEY]
 */
#include "kv.grpc.pb.h"
#include <new>
#include <cstddef>
#include <atomic>
#include <chrono>
#include <fstream>
#include <grpcpp/grpcpp.h>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>
#include <mutex>
#include <condition_variable>
#include <iomanip>

// Helper to read certificate files
std::string ReadFile(const std::string &path) {
  std::ifstream t(path);
  if (!t.is_open()) return "";
  return std::string((std::istreambuf_iterator<char>(t)),
                     std::istreambuf_iterator<char>());
}

// ── DynamicCluster Handler ───────────────────────────────────────────────
struct DynamicCluster {
  std::string ca_cert;
  std::string ssl_override = "kv-server";
  std::string jwt;

  // Background Refresh Controls
  std::string bootstrap_ep;
  std::thread refresh_thread;
  std::mutex refresh_mu;
  std::condition_variable refresh_cv;
  std::atomic<bool> stop_refresh{false};

  mutable std::mutex mu;
  std::vector<std::string> endpoints;
  std::vector<std::unique_ptr<kv::KVService::Stub>> stubs;
  
  std::vector<std::unique_ptr<std::atomic<long>>> node_ok;
  std::vector<std::unique_ptr<std::atomic<long>>> node_fail;

  const int CHANNELS_PER_PORT = 8; 

  bool init(const std::string &bootstrap, const std::string &api_key, const std::string &client_id) {
    bootstrap_ep = bootstrap;
    auto creds = ca_cert.empty() ? grpc::InsecureChannelCredentials() : grpc::SslCredentials(grpc::SslCredentialsOptions{ca_cert, "", ""});
    grpc::ChannelArguments args;
    if (!ca_cert.empty()) args.SetSslTargetNameOverride(ssl_override);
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
        std::cerr << "Login failed at bootstrap " << bootstrap << " : " << st.error_message() << "\n";
        return false;
      }
      jwt = resp.jwt_token();
    }

    refreshNodes(); // Initial Discovery

    // Start background refresh thread
    stop_refresh = false;
    refresh_thread = std::thread([this]() {
      while (!stop_refresh.load()) {
        std::unique_lock<std::mutex> lk(refresh_mu);
        refresh_cv.wait_for(lk, std::chrono::seconds(10));
        if (!stop_refresh.load()) {
          refreshNodes();
        }
      }
    });

    return true;
  }

  void refreshNodes() {
    auto creds = ca_cert.empty() ? grpc::InsecureChannelCredentials() : grpc::SslCredentials(grpc::SslCredentialsOptions{ca_cert, "", ""});
    grpc::ChannelArguments args;
    if (!ca_cert.empty()) args.SetSslTargetNameOverride(ssl_override);
    auto boot_ch = grpc::CreateCustomChannel(bootstrap_ep, creds, args);
    auto login_stub = kv::KVService::NewStub(boot_ch);

    grpc::ClientContext ctx;
    kv::Empty empty;
    kv::NodeList node_list;
    auto st = login_stub->GetLiveNodes(&ctx, empty, &node_list);
    
    std::vector<std::string> eps;
    if (!st.ok() || node_list.endpoints_size() == 0) {
      // Fallback if failing discovery
      std::string ip = bootstrap_ep.substr(0, bootstrap_ep.find_last_of(':'));
      for(int p=50063; p<=50070; ++p) eps.push_back(ip + ":" + std::to_string(p));
    } else {
      for(int i=0; i<node_list.endpoints_size(); ++i) eps.push_back(node_list.endpoints(i));
    }

    rebuildStubs(eps);
  }

  void triggerRefresh() {
    refresh_cv.notify_one();
  }

  void shutdown() {
    stop_refresh = true;
    refresh_cv.notify_all();
    if (refresh_thread.joinable()) {
      refresh_thread.join();
    }
  }

  void rebuildStubs(const std::vector<std::string> &eps) {
    auto creds = ca_cert.empty() ? grpc::InsecureChannelCredentials() : grpc::SslCredentials(grpc::SslCredentialsOptions{ca_cert, "", ""});
    std::lock_guard<std::mutex> lk(mu);
    if (eps == endpoints && !stubs.empty()) return; // No change

    endpoints = eps;
    stubs.clear();
    node_ok.clear();
    node_fail.clear();

    for (auto &ep : eps) {
      node_ok.push_back(std::make_unique<std::atomic<long>>(0));
      node_fail.push_back(std::make_unique<std::atomic<long>>(0));
      for (int c = 0; c < CHANNELS_PER_PORT; ++c) {
        grpc::ChannelArguments args;
        args.SetMaxReceiveMessageSize(-1);
        args.SetMaxSendMessageSize(-1);
        args.SetInt(GRPC_ARG_USE_LOCAL_SUBCHANNEL_POOL, 1);
        if (!ca_cert.empty()) args.SetSslTargetNameOverride(ssl_override);
        auto ch = grpc::CreateCustomChannel(ep, creds, args);
        stubs.push_back(kv::KVService::NewStub(ch));
      }
    }
  }

  kv::KVService::Stub* getStub(const std::string &key, int thread_id, size_t &shard_idx) const {
    std::lock_guard<std::mutex> lk(mu);
    if (stubs.empty()) return nullptr;
    size_t n = endpoints.size();
    shard_idx = std::hash<std::string>{}(key) % n;
    int stub_idx = (shard_idx * CHANNELS_PER_PORT) + (thread_id % CHANNELS_PER_PORT);
    return (stub_idx < stubs.size()) ? stubs[stub_idx].get() : nullptr;
  }
};

int main(int argc, char **argv) {
  if (argc < 4) {
    std::cout << "Usage: ./load_client_dynamic <THREADS> <SECONDS> <BOOTSTRAP_IP:PORT> [PAYLOAD] [API_KEY]\n"
              << "  e.g. ./load_client_dynamic 400 60 192.168.0.84:50063 64 supercloud-pass\n";
    return 0;
  }

  int threads = std::stoi(argv[1]);
  int target_seconds = std::stoi(argv[2]);
  std::string bootstrap = argv[3];
  int payload_bytes = (argc >= 5) ? std::stoi(argv[4]) : 64;
  std::string api_key = (argc >= 6) ? argv[5] : "initial-pass";

  std::string ca_cert = ReadFile("ca.crt");
  if (ca_cert.empty()) ca_cert = ReadFile("certs/ca.crt");

  DynamicCluster cluster;
  cluster.ca_cert = ca_cert;
  if (!cluster.init(bootstrap, api_key, "bench")) return 1;

  std::cout << "Cluster Init OK. Discovered " << cluster.endpoints.size() << " shards.\n";

  const long TOTAL_KEYS = 100000L;
  std::vector<std::string> all_keys(TOTAL_KEYS);
  for (long k = 0; k < TOTAL_KEYS; ++k) {
    char buf[32];
    int len = std::snprintf(buf, sizeof(buf), "k_%ld", k);
    all_keys[k].assign(buf, len);
  }

  std::string value(payload_bytes, 'x');
  std::atomic<long> total_ok{0}, total_fail{0}, total_latency_us{0};
  std::atomic<long> min_latency_us{2000000000L}, max_latency_us{0};

  auto start = std::chrono::steady_clock::now();
  std::vector<std::thread> pool;
  for (int t = 0; t < threads; ++t) {
    pool.emplace_back([&, t]() {
      long ok = 0, fail = 0, j = 0, thread_lat = 0;
      long thread_min = 2000000000L, thread_max = 0;
      unsigned int seed = t;

      while (true) {
        if ((j & 15) == 0) {
          if (std::chrono::duration_cast<std::chrono::seconds>(std::chrono::steady_clock::now() - start).count() >= target_seconds) break;
        }

        long k_idx = rand_r(&seed) % TOTAL_KEYS;
        const std::string &key = all_keys[k_idx];
        
        size_t shard_idx = 0;
        auto *stub = cluster.getStub(key, t, shard_idx);
        if (!stub) { 
            ++fail; ++j; 
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            continue; 
        }

        grpc::ClientContext ctx;
        ctx.AddMetadata("authorization", cluster.jwt);
        kv::SingleRequest req; req.set_type(kv::PUT); req.set_key(key); req.set_value(value);
        kv::SingleResponse resp;

        auto req_start = std::chrono::steady_clock::now();
        auto st = stub->ExecuteSingle(&ctx, req, &resp);
        auto req_end = std::chrono::steady_clock::now();

        if (st.ok() && resp.success()) {
          long lat = std::chrono::duration_cast<std::chrono::microseconds>(req_end - req_start).count();
          thread_lat += lat;
          if (lat < thread_min) thread_min = lat;
          if (lat > thread_max) thread_max = lat;
          ++ok;
          if (shard_idx < cluster.node_ok.size()) cluster.node_ok[shard_idx]->fetch_add(1, std::memory_order_relaxed);
        } else {
          ++fail;
          if (shard_idx < cluster.node_fail.size()) cluster.node_fail[shard_idx]->fetch_add(1, std::memory_order_relaxed);
          
          // Trigger asynchronous background refresh instantly
          cluster.triggerRefresh(); 
        }
        ++j;
      }
      total_ok.fetch_add(ok); total_fail.fetch_add(fail); total_latency_us.fetch_add(thread_lat);
      long cur_min = min_latency_us.load();
      while (thread_min < cur_min && !min_latency_us.compare_exchange_weak(cur_min, thread_min));
      long cur_max = max_latency_us.load();
      while (thread_max > cur_max && !max_latency_us.compare_exchange_weak(cur_max, thread_max));
    });
  }

  for (auto &th : pool) th.join();
  
  cluster.shutdown(); // Safely exit the background thread

  auto end = std::chrono::steady_clock::now();
  double elapsed = std::chrono::duration<double>(end - start).count();
  long ok_cnt = total_ok.load();

  std::cout << "\n--- Benchmark Results (" << threads << " threads, " << target_seconds << "s) ---\n"
            << "  Throughput:   " << (long)(ok_cnt / elapsed) << " req/s\n"
            << "  Avg Latency:  " << (long)((ok_cnt > 0) ? total_latency_us.load() / ok_cnt : 0) << " us\n"
            << "  Min Latency:  " << min_latency_us.load() << " us\n"
            << "  Max Latency:  " << max_latency_us.load() << " us\n"
            << "  Node Breakdown:\n";
  
  {
    std::lock_guard<std::mutex> lk(cluster.mu);
    for (size_t i = 0; i < cluster.endpoints.size(); ++i) {
      long ok_l = (i < cluster.node_ok.size()) ? cluster.node_ok[i]->load() : 0;
      long fail_l = (i < cluster.node_fail.size()) ? cluster.node_fail[i]->load() : 0;
      std::cout << "    [" << i << "] " << std::left << std::setw(20) << cluster.endpoints[i] 
                << " : OK=" << std::setw(8) << ok_l 
                << " FAIL=" << fail_l << "\n";
    }
  }
  std::cout << "--------------------------------------------------\n";
  return 0;
}
