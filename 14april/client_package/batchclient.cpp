// #include "kv.grpc.pb.h"
// #include <grpcpp/grpcpp.h>
// #include <iostream>
// #include <memory>
// #include <string>
// #include <thread>
// #include <vector>
// #include <atomic>
// #include <chrono>

// struct ClientCluster {
//   std::vector<std::string> endpoints;
//   std::vector<std::unique_ptr<kv::KVService::Stub>> stubs;
//   std::atomic<long> rr_{0};

//   bool init(const std::string& bootstrap_ep) {
//     auto boot_ch = grpc::CreateCustomChannel(bootstrap_ep, grpc::InsecureChannelCredentials(), grpc::ChannelArguments());
//     auto stub = kv::KVService::NewStub(boot_ch);

//     grpc::ClientContext ctx;
//     kv::Empty req;
//     kv::NodeList resp;
//     grpc::Status s = stub->GetLiveNodes(&ctx, req, &resp);
    
//     if (!s.ok() || resp.endpoints_size() == 0) {
//       std::cerr << "Discovery failed at " << bootstrap_ep << ". Using strictly bootstrap EP.\n";
//       endpoints.push_back(bootstrap_ep);
//     } else {
//       for (int i = 0; i < resp.endpoints_size(); ++i) {
//         endpoints.push_back(resp.endpoints(i));
//       }
//     }

//     for (const auto& ep : endpoints) {
//       grpc::ChannelArguments args;
//       args.SetMaxReceiveMessageSize(-1);
//       args.SetMaxSendMessageSize(-1);
//       // High-performance channels
//       for (int c = 0; c < 8; ++c) { 
//         stubs.push_back(kv::KVService::NewStub(grpc::CreateCustomChannel(ep, grpc::InsecureChannelCredentials(), args)));
//       }
//     }
//     return true;
//   }

//   kv::KVService::Stub* get_stub() {
//     return stubs[rr_.fetch_add(1, std::memory_order_relaxed) % stubs.size()].get();
//   }
// };

// int main(int argc, char** argv) {
//   if (argc < 4) {
//     std::cout << "Usage: ./batchclient <THREADS> <SECONDS> <BOOTSTRAP_EP> [PAYLOAD]\n";
//     return 0;
//   }

//   int threads = std::stoi(argv[1]);
//   int seconds = std::stoi(argv[2]);
//   std::string bootstrap = argv[3];
//   int payload_bytes = (argc >= 5) ? std::stoi(argv[4]) : 64;

//   ClientCluster cluster;
//   if (!cluster.init(bootstrap)) return 1;
//   std::cout << "Discovered " << cluster.endpoints.size() << " API nodes.\n";

//   std::vector<std::string> keys(100000);
//   for (int k = 0; k < 100000; ++k) keys[k] = "k_" + std::to_string(k);
//   std::string value(payload_bytes, 'x');

//   std::atomic<long> total_ok{0};
//   auto start = std::chrono::steady_clock::now();
//   std::vector<std::thread> pool;

//   for (int t = 0; t < threads; ++t) {
//     pool.emplace_back([&, t]() {
//       long ok = 0, j = 0;
//       unsigned int seed = t;
//       int BATCH_SIZE = 100;

//       while (true) {
//         if ((j & 15) == 0 && std::chrono::duration_cast<std::chrono::seconds>(std::chrono::steady_clock::now() - start).count() >= seconds) {
//           break;
//         }

//         auto* stub = cluster.get_stub();
//         grpc::ClientContext ctx;

//         kv::BatchRequest req;
//         kv::BatchResponse resp;
//         for (int b = 0; b < BATCH_SIZE; ++b) {
//           auto* r = req.add_requests();
//           r->set_type(kv::PUT);
//           r->set_key(keys[rand_r(&seed) % keys.size()]);
//           r->set_value(value);
//         }
//         auto s = stub->ExecuteBatch(&ctx, req, &resp);
//         if (s.ok()) {
//           int c = 0;
//           for (const auto& r : resp.responses()) if (r.success()) c++;
//           ok += c;
//         }

//         j++;
//       }
//       total_ok.fetch_add(ok);
//     });
//   }

//   for (auto& t : pool) t.join();
//   auto end = std::chrono::steady_clock::now();
//   double elapsed = std::chrono::duration<double>(end - start).count();

//   std::cout << "--- Custom Implementation kv_production7 ---\n";
//   std::cout << "Mode: batch | Threads: " << threads << " | Duration: " << elapsed << "s\n";
//   std::cout << "Total Throughput: " << (long)(total_ok.load() / elapsed) << " req/s\n";
  
//   return 0;
// }

#include "kv.grpc.pb.h"
#include <grpcpp/grpcpp.h>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>
#include <atomic>
#include <chrono>

struct ClientCluster {
  std::vector<std::string> endpoints;
  std::vector<std::unique_ptr<kv::KVService::Stub>> stubs;
  std::atomic<long> rr_{0};

  bool init(const std::string& bootstrap_ep) {
    auto boot_ch = grpc::CreateCustomChannel(bootstrap_ep, grpc::InsecureChannelCredentials(), grpc::ChannelArguments());
    auto stub = kv::KVService::NewStub(boot_ch);

    grpc::ClientContext ctx;
    kv::Empty req;
    kv::NodeList resp;
    grpc::Status s = stub->GetLiveNodes(&ctx, req, &resp);
    
    if (!s.ok() || resp.endpoints_size() == 0) {
      std::cerr << "Discovery failed at " << bootstrap_ep << ". Using strictly bootstrap EP.\n";
      endpoints.push_back(bootstrap_ep);
    } else {
      for (int i = 0; i < resp.endpoints_size(); ++i) {
        endpoints.push_back(resp.endpoints(i));
      }
    }

    for (const auto& ep : endpoints) {
      grpc::ChannelArguments args;
      args.SetMaxReceiveMessageSize(-1);
      args.SetMaxSendMessageSize(-1);
      // High-performance channels
      for (int c = 0; c < 8; ++c) { 
        stubs.push_back(kv::KVService::NewStub(grpc::CreateCustomChannel(ep, grpc::InsecureChannelCredentials(), args)));
      }
    }
    return true;
  }

  kv::KVService::Stub* get_stub() {
    return stubs[rr_.fetch_add(1, std::memory_order_relaxed) % stubs.size()].get();
  }
};

int main(int argc, char** argv) {
  if (argc < 4) {
    std::cout << "Usage: ./batchclient <THREADS> <SECONDS> <BOOTSTRAP_EP> [PAYLOAD]\n";
    return 0;
  }

  int threads = std::stoi(argv[1]);
  int seconds = std::stoi(argv[2]);
  std::string bootstrap = argv[3];
  int payload_bytes = (argc >= 5) ? std::stoi(argv[4]) : 64;

  ClientCluster cluster;
  if (!cluster.init(bootstrap)) return 1;
  std::cout << "Discovered " << cluster.endpoints.size() << " API nodes.\n";

  std::vector<std::string> keys(100000);
  for (int k = 0; k < 100000; ++k) keys[k] = "k_" + std::to_string(k);
  std::string value(payload_bytes, 'x');

  std::atomic<long> total_ok{0};
  auto start = std::chrono::steady_clock::now();
  std::vector<std::thread> pool;

  for (int t = 0; t < threads; ++t) {
    pool.emplace_back([&, t]() {
      long ok = 0, j = 0;
      unsigned int seed = t;
      int BATCH_SIZE = 100;

      while (true) {
        if (std::chrono::duration_cast<std::chrono::seconds>(std::chrono::steady_clock::now() - start).count() >= seconds) {
          break;
        }

        auto* stub = cluster.get_stub();
        grpc::ClientContext ctx;
        ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));

        kv::BatchRequest req;
        kv::BatchResponse resp;
        for (int b = 0; b < BATCH_SIZE; ++b) {
          auto* r = req.add_requests();
          r->set_type(kv::PUT);
          r->set_key(keys[rand_r(&seed) % keys.size()]);
          r->set_value(value);
        }
        auto s = stub->ExecuteBatch(&ctx, req, &resp);
        if (s.ok()) {
          int c = 0;
          for (const auto& r : resp.responses()) if (r.success()) c++;
          ok += c;
        }

        j++;
      }
      total_ok.fetch_add(ok);
    });
  }

  for (auto& t : pool) t.join();
  auto end = std::chrono::steady_clock::now();
  double elapsed = std::chrono::duration<double>(end - start).count();

  std::cout << "--- Custom Implementation kv_production7 ---\n";
  std::cout << "Mode: batch | Threads: " << threads << " | Duration: " << elapsed << "s\n";
  std::cout << "Total Throughput: " << (long)(total_ok.load() / elapsed) << " req/s\n";
  
  return 0;
}