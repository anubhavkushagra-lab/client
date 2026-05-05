/*
 * load_client_v8.cpp  -  Synchronous benchmark client (No Hashing)
 */
#include "kv.grpc.pb.h"
#include "discovery.grpc.pb.h"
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
#include <unordered_map>

std::string ReadFile(const std::string &path) {
  std::ifstream t(path);
  if (!t.is_open()) return "";
  return std::string((std::istreambuf_iterator<char>(t)), std::istreambuf_iterator<char>());
}

int main(int argc, char **argv) {
  if (argc < 3) {
    std::cout << "Usage: ./load_client_v8 <THREADS> <SECONDS> [SERVER_IP] [PAYLOAD_BYTES]\n";
    return 0;
  }

  int threads = std::stoi(argv[1]);
  int target_seconds = std::stoi(argv[2]);
  std::string server_ip = (argc >= 4) ? argv[3] : "127.0.0.1";
  int payload_bytes = (argc >= 5) ? std::stoi(argv[4]) : 64;

  std::string ca_cert;
  std::string cert_path;
  std::vector<std::string> paths = {"certs/ca_v8.crt", "../certs/ca_v8.crt", "ca.crt", "certs/ca.crt", "../certs/ca.crt", "build/ca.crt"};
  
  for (const auto& p : paths) {
      ca_cert = ReadFile(p);
      if (!ca_cert.empty()) {
          cert_path = p;
          break;
      }
  }

  if (ca_cert.empty()) {
      std::cout << "Warning: No CA certificate found. Using insecure credentials.\n";
  } else {
      std::cout << "Using CA certificate from: " << cert_path << " (" << ca_cert.length() << " bytes)\n";
  }

  grpc::SslCredentialsOptions ssl_opts;
  ssl_opts.pem_root_certs = ca_cert;
  auto channel_creds = ca_cert.empty() ? grpc::InsecureChannelCredentials() : grpc::SslCredentials(ssl_opts);

  // --- DISCOVERY PHASE ---
  std::vector<std::string> discovered_endpoints;
  {
      auto discovery_ch = grpc::CreateCustomChannel("ipv4:" + server_ip + ":50051", grpc::InsecureChannelCredentials(), grpc::ChannelArguments());
      auto discovery_stub = kv::discovery::DiscoveryService::NewStub(discovery_ch);
      grpc::ClientContext ctx;
      kv::discovery::GetNodesRequest d_req;
      d_req.set_client_version("v8-client");
      kv::discovery::GetNodesResponse d_resp;
      auto st = discovery_stub->GetHealthyNodes(&ctx, d_req, &d_resp);
      if (!st.ok() || d_resp.node_addresses_size() == 0) {
          std::cerr << "Login discovery fallback to localhost...\n";
          discovered_endpoints.push_back(server_ip + ":50063");
      } else {
          discovered_endpoints.push_back(d_resp.node_addresses(0));
      }
  }

  // --- LOGIN PHASE ---
  std::string jwt;
  {
    grpc::ChannelArguments login_args;
    if (!ca_cert.empty()) login_args.SetSslTargetNameOverride("kv-server");
    auto login_ch = grpc::CreateCustomChannel("ipv4:" + discovered_endpoints[0], channel_creds, login_args);
    auto login_stub = kv::KVService::NewStub(login_ch);
    grpc::ClientContext ctx;
    kv::LoginRequest req;
    kv::LoginResponse resp;
    req.set_api_key("initial-pass");
    req.set_client_id("bench_v8");
    auto st = login_stub->Login(&ctx, req, &resp);
    if (!st.ok()) { std::cerr << "Login failed: " << st.error_message() << "\n"; return 1; }
    jwt = resp.jwt_token();
    std::cout << "Login OK. Starting V8 Unary benchmark...\n";
  }

  // No upfront channel pool phase; created dynamically per-thread

  const long TOTAL_KEYS = 100000L;
  std::vector<std::string> all_keys(TOTAL_KEYS);
  for (long k = 0; k < TOTAL_KEYS; ++k) {
    all_keys[k] = "key_" + std::to_string(k);
  }

  std::string value(payload_bytes, 'y');
  std::atomic<long> total_ok{0};
  std::mutex stats_mutex;
  double global_min_lat = 1e9;
  double global_max_lat = 0;
  double global_sum_lat = 0;
  long global_count = 0;
  std::atomic<long> total_failed_rpcs{0};
  std::atomic<long> total_failed_ops{0};

  auto start = std::chrono::steady_clock::now();
  std::vector<std::thread> pool;
  for (int t = 0; t < threads; ++t) {
    pool.emplace_back([&, t]() {
      long ok = 0;
      double local_min = 1e9;
      double local_max = 0;
      double local_sum = 0;
      long local_count = 0;
      long failed_rpcs = 0;
      long failed_ops = 0;
      unsigned int seed = t;
      
      // Thread-local discovery stub
      auto discovery_ch = grpc::CreateCustomChannel("ipv4:" + server_ip + ":50051", grpc::InsecureChannelCredentials(), grpc::ChannelArguments());
      auto discovery_stub = kv::discovery::DiscoveryService::NewStub(discovery_ch);
      
      std::unordered_map<std::string, std::unique_ptr<kv::KVService::Stub>> local_stubs;

      while (true) {
        auto now = std::chrono::steady_clock::now();
        if (std::chrono::duration_cast<std::chrono::seconds>(now - start).count() >= target_seconds) break;

        const std::string &key = all_keys[rand_r(&seed) % TOTAL_KEYS];
        
        // --- PER-REQUEST DISCOVERY ---
        kv::discovery::GetNodesRequest d_req;
        d_req.set_client_version("v8-client");
        kv::discovery::GetNodesResponse d_resp;
        grpc::ClientContext d_ctx;
        auto d_st = discovery_stub->GetHealthyNodes(&d_ctx, d_req, &d_resp);
        
        std::string addr;
        if (!d_st.ok() || d_resp.node_addresses_size() == 0) {
            addr = server_ip + ":50063"; // fallback
        } else {
            addr = d_resp.node_addresses(0);
        }
        
        if (local_stubs.find(addr) == local_stubs.end()) {
            grpc::ChannelArguments args;
            if (!ca_cert.empty()) args.SetSslTargetNameOverride("kv-server");
            local_stubs[addr] = kv::KVService::NewStub(grpc::CreateCustomChannel("ipv4:" + addr, channel_creds, args));
        }
        
        auto *stub = local_stubs[addr].get();

        grpc::ClientContext ctx;
        ctx.AddMetadata("authorization", jwt);
        kv::SingleRequest req;
        kv::SingleResponse resp;
        req.set_type(kv::PUT);
        req.set_key(key);
        req.set_value(value);

        auto op_start = std::chrono::high_resolution_clock::now();
        auto st = stub->ExecuteSingle(&ctx, req, &resp);
        auto op_end = std::chrono::high_resolution_clock::now();

        if (st.ok()) {
            if (resp.success()) {
                ++ok;
                double lat_us = std::chrono::duration<double, std::micro>(op_end - op_start).count();
                local_sum += lat_us;
                local_count++;
                if (lat_us < local_min) local_min = lat_us;
                if (lat_us > local_max) local_max = lat_us;
            } else {
                failed_ops++;
            }
        } else {
            failed_rpcs++;
            failed_ops++;
        }
      }
      
      std::lock_guard<std::mutex> lock(stats_mutex);
      total_ok.fetch_add(ok, std::memory_order_relaxed);
      total_failed_rpcs.fetch_add(failed_rpcs, std::memory_order_relaxed);
      total_failed_ops.fetch_add(failed_ops, std::memory_order_relaxed);
      global_count += local_count;
      global_sum_lat += local_sum;
      if (local_count > 0) {
          if (local_min < global_min_lat) global_min_lat = local_min;
          if (local_max > global_max_lat) global_max_lat = local_max;
      }
    });
  }

  for (auto &th : pool) th.join();
  auto end = std::chrono::steady_clock::now();
  double elapsed = std::chrono::duration<double>(end - start).count();
  if (global_min_lat >= 1e9) global_min_lat = 0;
  double avg_lat = global_count > 0 ? (global_sum_lat / global_count) : 0;

  std::cout << "--------------------------------------\n";
  std::cout << "Total Successful Ops: " << total_ok.load() << "\n";
  std::cout << "Total Failed Ops:     " << total_failed_ops.load() << "\n";
  std::cout << "Total Failed RPCs:    " << total_failed_rpcs.load() << "\n";
  std::cout << "TPS: " << (long)(total_ok.load() / elapsed) << "\n";
  std::cout << "Avg Unary Latency (RTT): " << avg_lat / 1000.0 << " ms\n";
  std::cout << "Min Unary Latency (RTT): " << global_min_lat / 1000.0 << " ms\n";
  std::cout << "Max Unary Latency (RTT): " << global_max_lat / 1000.0 << " ms\n";
  std::cout << "--------------------------------------\n";
  return 0;
}