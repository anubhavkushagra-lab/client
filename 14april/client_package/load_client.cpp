// #include "kv.grpc.pb.h"
// #include <grpcpp/grpcpp.h>
// #include <iostream>
// #include <memory>
// #include <string>
// #include <thread>
// #include <vector>
// #include <atomic>
// #include <chrono>
// #include <mutex>
// #include <algorithm>

// // ─────────────────────────────────────────────────────────────────────────────
// // Fault-Tolerant Dynamic Cluster
// // - Calls GetLiveNodes() on init and every 30s in the background
// // - Per-endpoint failure counters: after 3 consecutive fails, remove from pool
// // - When refresh re-adds a recovered endpoint, it becomes available again
// // ─────────────────────────────────────────────────────────────────────────────
// static const int CHANNELS_PER_EP = 8;
// static const int FAIL_THRESHOLD  = 3;
// static const int REFRESH_SEC     = 30;

// struct Endpoint {
//   std::string addr;
//   std::vector<std::unique_ptr<kv::KVService::Stub>> stubs;
//   std::atomic<int>  consecutive_fails{0};
//   std::atomic<bool> alive{true};
// };

// struct ClientCluster {
//   mutable std::mutex mu_;
//   std::vector<std::shared_ptr<Endpoint>> eps_;
//   std::atomic<long> rr_{0};

//   std::string bootstrap_ep_;
//   std::thread refresh_thread_;
//   std::atomic<bool> stop_{false};

//   static std::unique_ptr<kv::KVService::Stub> makeStub(const std::string& addr) {
//     grpc::ChannelArguments args;
//     args.SetMaxReceiveMessageSize(-1);
//     args.SetMaxSendMessageSize(-1);
//     args.SetInt(GRPC_ARG_USE_LOCAL_SUBCHANNEL_POOL, 1);
//     return kv::KVService::NewStub(
//       grpc::CreateCustomChannel(addr, grpc::InsecureChannelCredentials(), args));
//   }

//   bool init(const std::string& bootstrap) {
//     bootstrap_ep_ = bootstrap;
//     auto discovered = discover(bootstrap);
//     if (discovered.empty()) {
//       std::cerr << "Discovery failed at " << bootstrap << ". Using bootstrap EP only.\n";
//       discovered.push_back(bootstrap);
//     }
//     rebuildPool(discovered);
//     std::cout << "Discovered " << discovered.size() << " API nodes.\n";

//     // Background refresh
//     refresh_thread_ = std::thread([this]() {
//       while (!stop_.load()) {
//         for (int i = 0; i < REFRESH_SEC * 10 && !stop_.load(); ++i)
//           std::this_thread::sleep_for(std::chrono::milliseconds(100));
//         if (stop_.load()) break;
//         auto fresh = discover(bootstrap_ep_);
//         if (!fresh.empty()) {
//           rebuildPool(fresh);
//           std::cout << "[discovery] Refreshed — " << fresh.size() << " live nodes.\n";
//         }
//       }
//     });
//     return true;
//   }

//   ~ClientCluster() {
//     stop_ = true;
//     if (refresh_thread_.joinable()) refresh_thread_.join();
//   }

//   std::vector<std::string> discover(const std::string& ep) {
//     auto ch = grpc::CreateCustomChannel(ep, grpc::InsecureChannelCredentials(), grpc::ChannelArguments());
//     auto stub = kv::KVService::NewStub(ch);
//     grpc::ClientContext ctx;
//     ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(3));
//     kv::Empty req;
//     kv::NodeList resp;
//     auto s = stub->GetLiveNodes(&ctx, req, &resp);
//     if (!s.ok() || resp.endpoints_size() == 0) return {};
//     std::vector<std::string> out;
//     for (int i = 0; i < resp.endpoints_size(); ++i)
//       out.push_back(resp.endpoints(i));
//     return out;
//   }

//   void rebuildPool(const std::vector<std::string>& addrs) {
//     std::lock_guard<std::mutex> lk(mu_);
//     // Preserve existing endpoints that are still alive — avoid reconnects
//     std::vector<std::shared_ptr<Endpoint>> next;
//     for (const auto& addr : addrs) {
//       auto it = std::find_if(eps_.begin(), eps_.end(),
//         [&](const std::shared_ptr<Endpoint>& e){ return e->addr == addr; });
//       if (it != eps_.end()) {
//         (*it)->alive = true;
//         (*it)->consecutive_fails = 0;
//         next.push_back(*it);
//       } else {
//         auto ep = std::make_shared<Endpoint>();
//         ep->addr = addr;
//         for (int c = 0; c < CHANNELS_PER_EP; ++c)
//           ep->stubs.push_back(makeStub(addr));
//         next.push_back(std::move(ep));
//       }
//     }
//     eps_ = std::move(next);
//   }

//   // Returns {stub, endpoint_index} or {nullptr, -1} if all dead
//   std::pair<kv::KVService::Stub*, int> getStub() {
//     std::lock_guard<std::mutex> lk(mu_);
//     int n = (int)eps_.size();
//     if (n == 0) return {nullptr, -1};
//     for (int attempt = 0; attempt < n; ++attempt) {
//       int idx = rr_.fetch_add(1, std::memory_order_relaxed) % n;
//       auto& ep = eps_[idx];
//       if (!ep->alive) continue;
//       int stub_idx = rr_.load() % CHANNELS_PER_EP;
//       return {ep->stubs[stub_idx].get(), idx};
//     }
//     return {nullptr, -1};
//   }

//   // Called after a successful RPC
//   void markOk(int ep_idx) {
//     std::lock_guard<std::mutex> lk(mu_);
//     if (ep_idx >= 0 && ep_idx < (int)eps_.size())
//       eps_[ep_idx]->consecutive_fails = 0;
//   }

//   // Called after a failed RPC — marks endpoint dead after threshold
//   void markFail(int ep_idx) {
//     std::lock_guard<std::mutex> lk(mu_);
//     if (ep_idx < 0 || ep_idx >= (int)eps_.size()) return;
//     auto& ep = eps_[ep_idx];
//     int fails = ++ep->consecutive_fails;
//     if (fails >= FAIL_THRESHOLD && ep->alive) {
//       ep->alive = false;
//       std::cerr << "[cluster] Node " << ep->addr << " marked DEAD after "
//                 << fails << " consecutive failures.\n";
//     }
//   }
// };

// int main(int argc, char** argv) {
//   if (argc < 4) {
//     std::cout << "Usage: ./load_client <THREADS> <SECONDS> <BOOTSTRAP_EP> [PAYLOAD]\n";
//     return 0;
//   }

//   int threads = std::stoi(argv[1]);
//   int seconds = std::stoi(argv[2]);
//   std::string bootstrap = argv[3];
//   int payload_bytes = (argc >= 5) ? std::stoi(argv[4]) : 64;

//   ClientCluster cluster;
//   if (!cluster.init(bootstrap)) return 1;

//   std::vector<std::string> keys(100000);
//   for (int k = 0; k < 100000; ++k) keys[k] = "k_" + std::to_string(k);
//   std::string value(payload_bytes, 'x');

//   std::atomic<long> total_ok{0};
//   std::atomic<long> total_latency_us{0};
//   std::atomic<long> min_latency_us{2000000000L};
//   std::atomic<long> max_latency_us{0};

//   auto start = std::chrono::steady_clock::now();
//   std::vector<std::thread> pool;

//   for (int t = 0; t < threads; ++t) {
//     pool.emplace_back([&, t]() {
//       long ok = 0, j = 0;
//       long thread_lat = 0;
//       long thread_min = 2000000000L, thread_max = 0;
//       unsigned int seed = t;

//       while (true) {
//         if ((j & 15) == 0 && std::chrono::duration_cast<std::chrono::seconds>(
//               std::chrono::steady_clock::now() - start).count() >= seconds) break;

//         auto [stub, ep_idx] = cluster.getStub();
//         if (!stub) { ++j; continue; }  // All nodes dead — fail immediately

//         grpc::ClientContext ctx;
//         kv::SingleRequest req;
//         kv::SingleResponse resp;
//         req.set_type(kv::PUT);
//         req.set_key(keys[rand_r(&seed) % keys.size()]);
//         req.set_value(value);

//         auto t0 = std::chrono::steady_clock::now();
//         auto s = stub->ExecuteSingle(&ctx, req, &resp);
//         auto t1 = std::chrono::steady_clock::now();

//         if (s.ok() && resp.success()) {
//           long lat = std::chrono::duration_cast<std::chrono::microseconds>(t1 - t0).count();
//           thread_lat += lat;
//           if (lat < thread_min) thread_min = lat;
//           if (lat > thread_max) thread_max = lat;
//           cluster.markOk(ep_idx);
//           ++ok;
//         } else {
//           cluster.markFail(ep_idx);
//         }
//         ++j;
//       }

//       total_ok.fetch_add(ok);
//       total_latency_us.fetch_add(thread_lat);
//       long cur_min = min_latency_us.load();
//       while (thread_min < cur_min && !min_latency_us.compare_exchange_weak(cur_min, thread_min));
//       long cur_max = max_latency_us.load();
//       while (thread_max > cur_max && !max_latency_us.compare_exchange_weak(cur_max, thread_max));
//     });
//   }

//   for (auto& t : pool) t.join();
//   auto end = std::chrono::steady_clock::now();
//   double elapsed = std::chrono::duration<double>(end - start).count();
//   long ok_cnt = total_ok.load();

//   std::cout << "--- Custom Implementation kv_production7 ---\n";
//   std::cout << "Mode: single | Threads: " << threads << " | Duration: " << elapsed << "s\n";
//   std::cout << "Total Throughput: " << (long)(ok_cnt / elapsed) << " req/s\n";
//   std::cout << "Avg Latency:      " << (ok_cnt > 0 ? total_latency_us.load() / ok_cnt : 0) << " us\n";
//   std::cout << "Min Latency:      " << (ok_cnt > 0 ? min_latency_us.load() : 0) << " us\n";
//   std::cout << "Max Latency:      " << (ok_cnt > 0 ? max_latency_us.load() : 0) << " us\n";

//   return 0;
// }



// version 2

#include "kv.grpc.pb.h"
#include <grpcpp/grpcpp.h>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>
#include <atomic>
#include <chrono>
#include <mutex>
#include <algorithm>

static const int CHANNELS_PER_EP = 8;
static const int FAIL_THRESHOLD  = 3;
static const int REFRESH_SEC     = 30;

struct StubPool {
  std::vector<kv::KVService::Stub*> raw;  
  int size{0};
  int num_eps{0};
};

struct Endpoint {
  std::string addr;
  std::vector<std::unique_ptr<kv::KVService::Stub>> owned_stubs;
  std::atomic<int>  consecutive_fails{0};
  std::atomic<bool> alive{true};
};

struct ClientCluster {
  std::mutex mu_;
  std::vector<std::shared_ptr<Endpoint>> endpoints_;

  std::shared_ptr<StubPool>   live_pool_;   
  std::atomic<long>           rr_{0};

  std::string       bootstrap_ep_;
  std::thread       refresh_thread_;
  std::atomic<bool> stop_{false};

  bool init(const std::string& bootstrap) {
    bootstrap_ep_ = bootstrap;
    auto discovered = discover(bootstrap);
    if (discovered.empty()) {
      std::cerr << "Discovery failed — using bootstrap only.\n";
      discovered.push_back(bootstrap);
    }
    rebuildPool(discovered);
    {
      auto pool = std::atomic_load(&live_pool_);
      std::cout << "Discovered " << endpoints_.size() << " API nodes ("
                << pool->size << " stubs total).\n";
    }

    refresh_thread_ = std::thread([this]() {
      while (!stop_) {
        for (int i = 0; i < REFRESH_SEC * 10 && !stop_; ++i)
          std::this_thread::sleep_for(std::chrono::milliseconds(100));
        if (stop_) break;
        auto fresh = discover(bootstrap_ep_);
        if (!fresh.empty()) {
          rebuildPool(fresh);
        }
      }
    });
    return true;
  }

  ~ClientCluster() {
    stop_ = true;
    if (refresh_thread_.joinable()) refresh_thread_.join();
  }

  // ── HOT PATH: Persistent stub selection per thread ────────────────────────
  // To maximize gRPC channel efficiency, we pin each thread to one endpoint
  // and one of its subchannels. This reduces connection churn.
  std::pair<kv::KVService::Stub*, int> getStub(int tid) {
    auto pool = std::atomic_load_explicit(&live_pool_, std::memory_order_acquire);
    if (!pool || pool->num_eps == 0) return {nullptr, -1};
    
    // 1. Pick an endpoint for this thread (stable)
    int ep_idx = tid % pool->num_eps;
    // 2. Pick a stub within that endpoint's range
    int base = ep_idx * CHANNELS_PER_EP;
    int offset = (rr_.fetch_add(1, std::memory_order_relaxed)) % CHANNELS_PER_EP;
    int idx = base + offset;
    
    if (idx >= pool->size) return {nullptr, -1};
    return {pool->raw[idx], idx};
  }

  void markOk(int stub_idx) {}

  void markFail(int stub_idx) {
    auto pool = std::atomic_load_explicit(&live_pool_, std::memory_order_acquire);
    if (!pool || stub_idx < 0 || stub_idx >= pool->size) return;
    kv::KVService::Stub* target = pool->raw[stub_idx];
    
    std::lock_guard<std::mutex> lk(mu_);
    for (auto& ep : endpoints_) {
      for (auto& owned : ep->owned_stubs) {
        if (owned.get() == target) {
          if (++ep->consecutive_fails >= FAIL_THRESHOLD && ep->alive) {
            ep->alive = false;
            std::cerr << "[cluster] Node " << ep->addr << " marked DEAD.\n";
            publishPool(); 
          }
          return;
        }
      }
    }
  }

private:
  std::vector<std::string> discover(const std::string& ep) {
    auto ch = grpc::CreateCustomChannel(ep, grpc::InsecureChannelCredentials(), grpc::ChannelArguments());
    auto stub = kv::KVService::NewStub(ch);
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(3));
    kv::Empty req; kv::NodeList resp;
    auto s = stub->GetLiveNodes(&ctx, req, &resp);
    if (!s.ok()) return {};
    std::vector<std::string> out;
    for (int i = 0; i < resp.endpoints_size(); ++i)
      out.push_back(resp.endpoints(i));
    return out;
  }

  static std::unique_ptr<kv::KVService::Stub> makeStub(const std::string& addr) {
    grpc::ChannelArguments args;
    args.SetMaxReceiveMessageSize(-1);
    args.SetMaxSendMessageSize(-1);
    args.SetInt(GRPC_ARG_USE_LOCAL_SUBCHANNEL_POOL, 1);
    return kv::KVService::NewStub(
      grpc::CreateCustomChannel(addr, grpc::InsecureChannelCredentials(), args));
  }

  void rebuildPool(const std::vector<std::string>& addrs) {
    std::lock_guard<std::mutex> lk(mu_);
    std::vector<std::shared_ptr<Endpoint>> next;
    for (const auto& addr : addrs) {
      auto it = std::find_if(endpoints_.begin(), endpoints_.end(),
        [&](const std::shared_ptr<Endpoint>& e){ return e->addr == addr; });
      if (it != endpoints_.end()) {
        (*it)->alive = true;
        (*it)->consecutive_fails = 0;
        next.push_back(*it);
      } else {
        auto ep = std::make_shared<Endpoint>();
        ep->addr = addr;
        for (int c = 0; c < CHANNELS_PER_EP; ++c)
          ep->owned_stubs.push_back(makeStub(addr));
        next.push_back(std::move(ep));
      }
    }
    endpoints_ = std::move(next);
    publishPool();
  }

  void publishPool() {
    auto pool = std::make_shared<StubPool>();
    int alive_eps = 0;
    for (auto& ep : endpoints_) {
      if (!ep->alive) continue;
      alive_eps++;
      for (auto& s : ep->owned_stubs)
        pool->raw.push_back(s.get());
    }
    pool->size = (int)pool->raw.size();
    pool->num_eps = alive_eps;
    std::atomic_store_explicit(&live_pool_, pool, std::memory_order_release);
  }
};

int main(int argc, char** argv) {
  if (argc < 4) {
    std::cout << "Usage: ./load_client <THREADS> <SECONDS> <BOOTSTRAP_EP> [PAYLOAD]\n";
    return 0;
  }

  int threads        = std::stoi(argv[1]);
  int seconds        = std::stoi(argv[2]);
  std::string bootstrap = argv[3];
  int payload_bytes  = (argc >= 5) ? std::stoi(argv[4]) : 64;

  ClientCluster cluster;
  if (!cluster.init(bootstrap)) return 1;

  std::vector<std::string> keys(100000);
  for (int k = 0; k < 100000; ++k) keys[k] = "k_" + std::to_string(k);
  std::string value(payload_bytes, 'x');

  std::atomic<long> total_ok{0};
  std::atomic<long> total_latency_us{0};
  std::atomic<long> min_latency_us{2000000000L};
  std::atomic<long> max_latency_us{0};

  auto start = std::chrono::steady_clock::now();
  std::vector<std::thread> pool;

  for (int t = 0; t < threads; ++t) {
    pool.emplace_back([&, t]() {
      long ok = 0, j = 0;
      long thread_lat = 0;
      long thread_min = 2000000000L, thread_max = 0;
      unsigned int seed = t;

      while (true) {
        if ((j & 15) == 0 && std::chrono::duration_cast<std::chrono::seconds>(
              std::chrono::steady_clock::now() - start).count() >= seconds) break;

        auto [stub, stub_idx] = cluster.getStub(t);
        if (!stub) { ++j; continue; }

        grpc::ClientContext ctx;
        kv::SingleRequest req;
        kv::SingleResponse resp;
        req.set_type(kv::PUT);
        req.set_key(keys[rand_r(&seed) % keys.size()]);
        req.set_value(value);

        auto t0 = std::chrono::steady_clock::now();
        auto s  = stub->ExecuteSingle(&ctx, req, &resp);
        auto t1 = std::chrono::steady_clock::now();

        if (s.ok() && resp.success()) {
          long lat = std::chrono::duration_cast<std::chrono::microseconds>(t1 - t0).count();
          thread_lat += lat;
          if (lat < thread_min) thread_min = lat;
          if (lat > thread_max) thread_max = lat;
          cluster.markOk(stub_idx);
          ++ok;
        } else {
          cluster.markFail(stub_idx);
        }
        ++j;
      }

      total_ok.fetch_add(ok);
      total_latency_us.fetch_add(thread_lat);
      long cur_min = min_latency_us.load();
      while (thread_min < cur_min && !min_latency_us.compare_exchange_weak(cur_min, thread_min));
      long cur_max = max_latency_us.load();
      while (thread_max > cur_max && !max_latency_us.compare_exchange_weak(cur_max, thread_max));
    });
  }

  for (auto& t : pool) t.join();
  auto end     = std::chrono::steady_clock::now();
  double elapsed = std::chrono::duration<double>(end - start).count();
  long ok_cnt  = total_ok.load();

  std::cout << "--- Custom Implementation kv_production7 ---\n";
  std::cout << "Mode: single | Threads: " << threads << " | Duration: " << elapsed << "s\n";
  std::cout << "Total Throughput: " << (long)(ok_cnt / elapsed) << " req/s\n";
  std::cout << "Avg Latency:      " << (ok_cnt > 0 ? total_latency_us.load() / ok_cnt : 0) << " us\n";
  std::cout << "Min Latency:      " << (ok_cnt > 0 ? min_latency_us.load() : 0) << " us\n";
  std::cout << "Max Latency:      " << (ok_cnt > 0 ? max_latency_us.load() : 0) << " us\n";

  return 0;
}