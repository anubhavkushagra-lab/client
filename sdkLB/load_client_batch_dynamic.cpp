/*
 * load_client_batch_dynamic.cpp  -  High-Throughput Dynamic Batch Client
 *
 * This version merges batching mechanics with dynamic node discovery:
 *   1. Discovery via bootstrap node (GetLiveNodes)
 *   2. Grouping keys and batching requests identically to load_client_batch
 *   3. Background refresh every 10s, with immediate trigger on failures
 *   4. Fail-fast semantics: RPC error does not retry within the batch
 *
 * Usage:  ./load_client_batch_dynamic <THREADS> <SECONDS> <BOOTSTRAP_IP:PORT> [PAYLOAD_BYTES] [API_KEY]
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

static std::string ReadFile(const std::string &path) {
  std::ifstream t(path);
  if (!t.is_open()) return "";
  return std::string((std::istreambuf_iterator<char>(t)),
                     std::istreambuf_iterator<char>());
}

const int CHANNELS_PER_PORT = 32;

struct DynamicBatchCluster {
  std::string ca_cert;
  std::string ssl_override = "kv-server";
  std::string jwt;
  std::string bootstrap_ep;
  std::string api_key;
  std::string client_id;

  mutable std::mutex mu;
  std::vector<std::string> endpoints;
  // stubs_per_node[node_idx][channel_idx]
  std::vector<std::vector<std::unique_ptr<kv::KVService::Stub>>> stubs_per_node;

  std::vector<std::unique_ptr<std::atomic<long>>> node_ok;
  std::vector<std::unique_ptr<std::atomic<long>>> node_fail;

  // Background refresh mechanics
  std::thread refresh_thread;
  std::mutex refresh_mu;
  std::condition_variable refresh_cv;
  std::atomic<bool> stop_refresh{false};

  bool init(const std::string &bootstrap, const std::string &api_k, const std::string &client_i) {
    bootstrap_ep = bootstrap;
    api_key = api_k;
    client_id = client_i;

    auto creds = ca_cert.empty() ? grpc::InsecureChannelCredentials() : grpc::SslCredentials(grpc::SslCredentialsOptions{ca_cert, "", ""});
    grpc::ChannelArguments args;
    if (!ca_cert.empty()) args.SetSslTargetNameOverride(ssl_override);
    
    auto boot_ch = grpc::CreateCustomChannel(bootstrap_ep, creds, args);
    auto login_stub = kv::KVService::NewStub(boot_ch);

    // 1. Login
    {
      grpc::ClientContext ctx;
      kv::LoginRequest req;
      kv::LoginResponse resp;
      req.set_api_key(api_key);
      req.set_client_id(client_id);
      auto st = login_stub->Login(&ctx, req, &resp);
      if (!st.ok() || resp.jwt_token().empty()) {
        std::cerr << "Login failed at bootstrap " << bootstrap_ep << " : " << st.error_message() << "\n";
        return false;
      }
      jwt = resp.jwt_token();
    }

    // 2. Initial Discover
    refreshNodes();

    // 3. Start background refresh thread
    stop_refresh = false;
    refresh_thread = std::thread([this]() {
      while (!stop_refresh.load()) {
        std::unique_lock<std::mutex> lk(refresh_mu);
        // Wait for 10 seconds OR for a trigger via refresh_cv
        if (refresh_cv.wait_for(lk, std::chrono::seconds(10)) == std::cv_status::timeout) {
          // Timeout reached, naturally refresh
        } else {
          // Triggered early by an error, if not stopped, refresh
        }
        if (!stop_refresh.load()) {
          refreshNodes();
        }
      }
    });

    return true;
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
      std::cerr << "[WARN] GetLiveNodes failed, falling back to static 8-shard assumed list based on bootstrap.\n";
      std::string ip = bootstrap_ep.substr(0, bootstrap_ep.find_last_of(':'));
      for(int p=50063; p<=50070; ++p) eps.push_back(ip + ":" + std::to_string(p));
    } else {
      for(int i=0; i<node_list.endpoints_size(); ++i) eps.push_back(node_list.endpoints(i));
    }

    std::lock_guard<std::mutex> lk(mu);
    // Optimization: avoid recreation if list is identical
    if (eps == endpoints && !stubs_per_node.empty()) {
      return; 
    }

    endpoints = eps;
    stubs_per_node.clear();
    node_ok.clear();
    node_fail.clear();

    for (auto &ep : endpoints) {
      node_ok.push_back(std::make_unique<std::atomic<long>>(0));
      node_fail.push_back(std::make_unique<std::atomic<long>>(0));
      
      std::vector<std::unique_ptr<kv::KVService::Stub>> node_stubs;
      for (int c = 0; c < CHANNELS_PER_PORT; ++c) {
        grpc::ChannelArguments cargs;
        cargs.SetMaxReceiveMessageSize(-1);
        cargs.SetMaxSendMessageSize(-1);
        cargs.SetInt(GRPC_ARG_USE_LOCAL_SUBCHANNEL_POOL, 1);
        cargs.SetInt(GRPC_ARG_HTTP2_MAX_PINGS_WITHOUT_DATA, 0);
        cargs.SetInt(GRPC_ARG_KEEPALIVE_TIME_MS, 10000);
        if (!ca_cert.empty()) cargs.SetSslTargetNameOverride(ssl_override);
        auto ch = grpc::CreateCustomChannel(ep, creds, cargs);
        node_stubs.push_back(kv::KVService::NewStub(ch));
      }
      stubs_per_node.push_back(std::move(node_stubs));
    }
  }

  size_t getShardCount() const {
    std::lock_guard<std::mutex> lk(mu);
    return endpoints.size();
  }

  kv::KVService::Stub* getStub(size_t node_idx, int chan_idx, std::string& out_ep) {
    std::lock_guard<std::mutex> lk(mu);
    if (stubs_per_node.empty()) return nullptr;
    node_idx = node_idx % stubs_per_node.size();
    out_ep = endpoints[node_idx];
    return stubs_per_node[node_idx][chan_idx % CHANNELS_PER_PORT].get();
  }
};

int main(int argc, char **argv) {
  if (argc < 4) {
    std::cout << "Usage: ./load_client_batch_dynamic <THREADS> <SECONDS> <BOOTSTRAP_IP:PORT> [PAYLOAD] [API_KEY]\n"
              << "  e.g. ./load_client_batch_dynamic 400 30 192.168.0.84:50063 64 supercloud-pass\n";
    return 0;
  }

  int threads = std::stoi(argv[1]);
  int target_seconds = std::stoi(argv[2]);
  std::string bootstrap = argv[3];
  int payload_bytes = (argc >= 5) ? std::stoi(argv[4]) : 64;
  std::string api_key = (argc >= 6) ? argv[5] : "initial-pass";

  const int MIN_BATCH = 500;
  const int MAX_BATCH = 2000;
  const int FLUSH_DEADLINE_US = 500;

  // SSL/TLS Setup
  std::string ca_cert = ReadFile("ca.crt");
  if (ca_cert.empty()) ca_cert = ReadFile("../certs/ca.crt");

  DynamicBatchCluster cluster;
  cluster.ca_cert = ca_cert;
  if (!cluster.init(bootstrap, api_key, "batch_dyn_bench")) {
    return 1;
  }

  std::cout << "Dynamic Batch Cluster Init OK. Discovered " << cluster.getShardCount() << " initial shards.\n";

  // Pre-generate keys
  const long TOTAL_KEYS = 5000000L;
  std::vector<std::string> all_keys(TOTAL_KEYS);
  for (long k = 0; k < TOTAL_KEYS; ++k) {
    char buf[40];
    int len = std::snprintf(buf, sizeof(buf), "k_%ld", k);
    all_keys[k].assign(buf, len);
  }

  std::string value(payload_bytes, 'x');
  std::atomic<long> total_ok{0}, total_fail{0};

  auto start = std::chrono::steady_clock::now();
  std::vector<std::thread> pool;

  for (int t = 0; t < threads; ++t) {
    pool.emplace_back([&, t]() {
      long ok = 0, fail = 0;
      unsigned int seed = static_cast<unsigned int>(t) + std::chrono::system_clock::now().time_since_epoch().count();

      // Channel allocation isolated to the thread
      const int chan_idx = t;

      kv::BatchRequest batch_req;
      kv::BatchResponse batch_resp;
      batch_req.mutable_requests()->Reserve(MAX_BATCH);

      using clock = std::chrono::steady_clock;
      using us = std::chrono::microseconds;
      const auto deadline_dur = us(FLUSH_DEADLINE_US);

      long j = 0;
      while (true) {
        // Benchmark time stop
        if ((j & 15) == 0) {
          if (std::chrono::duration_cast<std::chrono::seconds>(clock::now() - start).count() >= target_seconds) {
            break;
          }
        }

        // Fetch current active shard layout
        size_t node_count = cluster.getShardCount();
        if (node_count == 0) { 
            std::this_thread::sleep_for(std::chrono::milliseconds(100)); 
            continue; 
        }

        size_t my_shard = t % node_count;
        std::string current_ep;
        auto *stub = cluster.getStub(my_shard, chan_idx, current_ep);
        
        if (!stub) { 
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            continue; 
        }

        batch_req.Clear();
        int count = 0;
        auto batch_start = clock::now();

        while (count < MAX_BATCH) {
          long k_idx = rand_r(&seed) % TOTAL_KEYS;
          
          kv::SingleRequest *req = batch_req.add_requests();
          req->set_type(kv::PUT);
          req->set_key(all_keys[k_idx]);
          req->set_value(value);
          ++count;

          if (count >= MIN_BATCH) {
            auto el = std::chrono::duration_cast<us>(clock::now() - batch_start);
            if (el >= deadline_dur) break;
          }
        }

        grpc::ClientContext ctx;
        ctx.AddMetadata("authorization", cluster.jwt);
        batch_resp.Clear();

        auto st = stub->ExecuteBatch(&ctx, batch_req, &batch_resp);
        if (st.ok()) {
          long ok_cnt = 0;
          for (int i = 0; i < batch_resp.responses_size(); ++i) {
            if (batch_resp.responses(i).success()) ok_cnt++;
          }
          ok += ok_cnt;
          fail += (count - ok_cnt);
          
          cluster.node_ok[my_shard]->fetch_add(ok_cnt, std::memory_order_relaxed);
          cluster.node_fail[my_shard]->fetch_add(count - ok_cnt, std::memory_order_relaxed);
        } else {
          // Fast failure without retry 
          fail += count;
          cluster.node_fail[my_shard]->fetch_add(count, std::memory_order_relaxed);
          
          static std::atomic<bool> printed{false};
          if (!printed.exchange(true)) {
             std::cerr << "\n[WARN] GRPC batch error (triggering immediate list refresh): " << st.error_message() << "\n\n";
          }
          
          // Trigger asynchronous background refresh
          cluster.triggerRefresh();
        }
        ++j;
      }
      
      total_ok.fetch_add(ok, std::memory_order_relaxed);
      total_fail.fetch_add(fail, std::memory_order_relaxed);
    });
  }

  for (auto &th : pool) th.join();
  
  cluster.shutdown();

  auto end = std::chrono::steady_clock::now();
  double elapsed = std::chrono::duration<double>(end - start).count();
  long ok_val = total_ok.load();

  std::cout << "\n--- DYNAMIC BATCH Benchmark Results ---\n"
            << "  Threads:      " << threads << "\n"
            << "  Min batch:    " << MIN_BATCH << "\n"
            << "  Max batch:    " << MAX_BATCH << "\n"
            << "  Successful:   " << ok_val << "\n"
            << "  Failed:       " << total_fail.load() << "\n"
            << "  Elapsed:      " << elapsed << " s\n"
            << "  Throughput:   " << static_cast<long>(ok_val / elapsed) << " req/s\n"
            << "  Node Breakdown (Final Shard Layout):\n";
            
  {
    std::lock_guard<std::mutex> lk(cluster.mu);
    for (size_t i = 0; i < cluster.endpoints.size(); ++i) {
      long n_ok = cluster.node_ok.size() > i ? cluster.node_ok[i]->load() : 0;
      long n_fail = cluster.node_fail.size() > i ? cluster.node_fail[i]->load() : 0;
      std::cout << "    [" << i << "] " << std::left << std::setw(20) << cluster.endpoints[i] 
                << " : OK=" << std::setw(8) << n_ok 
                << " FAIL=" << n_fail << "\n";
    }
  }
  std::cout << "-------------------------------------------\n";

  return 0;
}
