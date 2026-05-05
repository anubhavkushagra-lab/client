/*
 * batch_client.cpp - ULTRA-High-Throughput Batch Client Example (KV V8 SDK)
 * Target: 1,000,000 TPS Performance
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

std::string ReadFile(const std::string &path) {
  std::ifstream t(path);
  if (!t.is_open()) return "";
  return std::string((std::istreambuf_iterator<char>(t)), std::istreambuf_iterator<char>());
}

std::string Sanitize(std::string s) {
  std::string res;
  for (unsigned char c : s) {
    if (c > 32 && c < 127 && c != '\'' && c != '\"') res += c;
  }
  return res;
}

int main(int argc, char **argv) {
  if (argc < 3) {
    std::cout << "Usage: ./batch_client <THREADS> <SECONDS> [SERVER_IP] [BATCH_SIZE]\n";
    return 0;
  }

  int threads = std::stoi(argv[1]);
  int target_seconds = std::stoi(argv[2]);
  std::string server_ip = (argc >= 4) ? argv[3] : "127.0.0.1";
  int batch_size = (argc >= 5) ? std::stoi(argv[4]) : 3000;

  // SSL Setup
  std::string ca_cert = ReadFile("ca.crt");
  if (ca_cert.empty()) ca_cert = ReadFile("certs/ca.crt");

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
      d_req.set_client_version("v8-sdk-batch");
      kv::discovery::GetNodesResponse d_resp;
      auto st = discovery_stub->GetHealthyNodes(&ctx, d_req, &d_resp);
      if (!st.ok() || d_resp.node_addresses_size() == 0) {
          std::cerr << "Discovery failed. Falling back to defaults...\n";
          for (int p = 50063; p <= 50070; ++p) discovered_endpoints.push_back(server_ip + ":" + std::to_string(p));
      } else {
          for (const auto& e : d_resp.node_addresses()) {
              std::string clean = Sanitize(e);
              if (!clean.empty()) {
                  discovered_endpoints.push_back("ipv4:" + clean);
              }
          }
          std::cout << "Discovered " << discovered_endpoints.size() << " API nodes.\n";
      }
  }

  // --- LOGIN PHASE ---
  std::string jwt;
  {
    grpc::ChannelArguments login_args;
    if (!ca_cert.empty()) login_args.SetSslTargetNameOverride("kv-server");
    auto login_ch = grpc::CreateCustomChannel(discovered_endpoints[0], channel_creds, login_args);
    auto login_stub = kv::KVService::NewStub(login_ch);
    grpc::ClientContext ctx;
    kv::LoginRequest req;
    kv::LoginResponse resp;
    char* env_key = std::getenv("KV_API_KEY");
    char* env_id = std::getenv("KV_CLIENT_ID");
    req.set_api_key(env_key ? env_key : "initial-pass");
    req.set_client_id(env_id ? env_id : "batch_sdk_v8");
    auto st = login_stub->Login(&ctx, req, &resp);
    if (!st.ok()) { std::cerr << "Login failed: " << st.error_message() << "\n"; return 1; }
    jwt = resp.jwt_token();
    std::cout << "Login OK. Starting V8 ULTRA-Batch benchmark (batch=" << batch_size << ")...\n";
  }

  // --- CHANNEL POOL PHASE ---
  const int CHANNELS_PER_PORT = 4;
  std::vector<std::unique_ptr<kv::KVService::Stub>> stubs;
  for (const auto& addr : discovered_endpoints) {
    for (int c = 0; c < CHANNELS_PER_PORT; ++c) {
      grpc::ChannelArguments args;
      args.SetMaxReceiveMessageSize(-1); args.SetMaxSendMessageSize(-1);
      if (!ca_cert.empty()) args.SetSslTargetNameOverride("kv-server");
      auto ch = grpc::CreateCustomChannel(addr, channel_creds, args);
      stubs.push_back(kv::KVService::NewStub(ch));
    }
  }

  std::string value(64, 'z');
  std::atomic<long> total_ok{0};
  std::mutex stats_mutex;
  long global_batch_count = 0;
  double global_min_lat = 1e9;
  double global_max_lat = 0;
  double global_sum_lat = 0;
  std::atomic<long> total_failed_rpcs{0};
  std::atomic<long> total_failed_ops{0};

  auto start = std::chrono::steady_clock::now();
  std::vector<std::thread> pool;
  for (int t = 0; t < threads; ++t) {
    pool.emplace_back([&, t, batch_size]() {
      long ok = 0;
      long local_batches = 0;
      double local_min = 1e9;
      double local_max = 0;
      double local_sum = 0;
      long failed_rpcs = 0;
      long failed_ops = 0;
      unsigned int seed = t;

      while (true) {
        auto now = std::chrono::steady_clock::now();
        if (std::chrono::duration_cast<std::chrono::seconds>(now - start).count() >= target_seconds) break;

        auto *stub = stubs[t % stubs.size()].get();
        kv::BatchRequest b_req;
        b_req.mutable_requests()->Reserve(batch_size);
        for (int i = 0; i < batch_size; ++i) {
          auto *r = b_req.add_requests();
          r->set_type(kv::PUT);
          r->set_key("key_" + std::to_string(rand_r(&seed) % 1000000));
          r->set_value(value);
        }

        grpc::ClientContext ctx;
        ctx.AddMetadata("authorization", jwt);
        kv::BatchResponse b_resp;
        
        auto op_start = std::chrono::high_resolution_clock::now();
        auto st = stub->ExecuteBatch(&ctx, b_req, &b_resp);
        auto op_end = std::chrono::high_resolution_clock::now();

        if (st.ok()) {
            int successful_in_batch = 0;
            for (int i = 0; i < b_resp.responses_size(); ++i) {
                if (b_resp.responses(i).success()) {
                    ++successful_in_batch;
                } else {
                    failed_ops++;
                }
            }
            
            if (successful_in_batch > 0) {
                ok += successful_in_batch;
                local_batches++;
                double lat_us = std::chrono::duration<double, std::micro>(op_end - op_start).count();
                local_sum += lat_us;
                if (lat_us < local_min) local_min = lat_us;
                if (lat_us > local_max) local_max = lat_us;
            }
        } else {
            failed_rpcs++;
            failed_ops += batch_size; // Entire batch failed
        }
      }
      
      std::lock_guard<std::mutex> lock(stats_mutex);
      total_ok.fetch_add(ok, std::memory_order_relaxed);
      total_failed_rpcs.fetch_add(failed_rpcs, std::memory_order_relaxed);
      total_failed_ops.fetch_add(failed_ops, std::memory_order_relaxed);
      global_batch_count += local_batches;
      global_sum_lat += local_sum;
      if (local_batches > 0) {
          if (local_min < global_min_lat) global_min_lat = local_min;
          if (local_max > global_max_lat) global_max_lat = local_max;
      }
    });
  }

  for (auto &th : pool) th.join();
  auto end = std::chrono::steady_clock::now();
  double elapsed = std::chrono::duration<double>(end - start).count();

  if (global_min_lat >= 1e9) global_min_lat = 0;
  double avg_lat = global_batch_count > 0 ? (global_sum_lat / global_batch_count) : 0;

  std::cout << "--------------------------------------\n";
  std::cout << "Total Successful Ops: " << total_ok.load() << "\n";
  std::cout << "Total Failed Ops:     " << total_failed_ops.load() << "\n";
  std::cout << "Total Failed RPCs:    " << total_failed_rpcs.load() << "\n";
  std::cout << "TPS: " << (long)(total_ok.load() / elapsed) << "\n";
  std::cout << "Avg Batch Latency (RTT): " << avg_lat / 1000.0 << " ms\n";
  std::cout << "Min Batch Latency (RTT): " << global_min_lat / 1000.0 << " ms\n";
  std::cout << "Max Batch Latency (RTT): " << global_max_lat / 1000.0 << " ms\n";
  std::cout << "--------------------------------------\n";
  return 0;
}
