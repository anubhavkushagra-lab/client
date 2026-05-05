/*
 * load_client_v8.cpp  -  Synchronous benchmark client (No Hashing)
 *  Key fix: one dedicated channel/stub per thread → eliminates gRPC mutex contention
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

int main(int argc, char **argv) {
  if (argc < 3) {
    std::cout << "Usage: ./load_client_v8 <THREADS> <SECONDS> [SERVER_IP] [PAYLOAD_BYTES]\n";
    return 0;
  }

  int threads = std::stoi(argv[1]);
  int target_seconds = std::stoi(argv[2]);
  std::string server_ip = (argc >= 4) ? argv[3] : "127.0.0.1";
  int payload_bytes = (argc >= 5) ? std::stoi(argv[4]) : 64;

  // Find ca.crt — check relative paths and absolute project root
  std::string ca_cert = ReadFile("ca.crt");
  if (ca_cert.empty()) ca_cert = ReadFile("../ca.crt");
  if (ca_cert.empty()) ca_cert = ReadFile("certs/ca.crt");

  grpc::SslCredentialsOptions ssl_opts;
  ssl_opts.pem_root_certs = ca_cert;
  
  auto channel_creds = ca_cert.empty()
      ? grpc::InsecureChannelCredentials()
      : grpc::SslCredentials(ssl_opts);

  if (ca_cert.empty())
    std::cerr << "WARNING: ca.crt not found or empty, using insecure credentials\n";
  else
    std::cout << "TLS enabled with ca.crt (" << ca_cert.size() << " bytes)\n";

  // --- DISCOVERY PHASE ---
  std::vector<std::string> discovered_endpoints;
  {
    grpc::ChannelArguments disc_args;
    if (!ca_cert.empty()) disc_args.SetSslTargetNameOverride("kv-server");

    auto discovery_ch = grpc::CreateCustomChannel(
        "ipv4:" + server_ip + ":50063", channel_creds, disc_args);
    auto discovery_stub = kv::KVService::NewStub(discovery_ch);
    grpc::ClientContext ctx;
    kv::Empty d_req;
    kv::NodeList d_resp;
    auto st = discovery_stub->GetLiveNodes(&ctx, d_req, &d_resp);
    if (!st.ok() || d_resp.endpoints_size() == 0) {
      std::cerr << "Discovery failed (" << st.error_message() << ") — using fallback list (50063-50070)\n";
      for (int p = 50063; p <= 50070; ++p)
        discovered_endpoints.push_back(server_ip + ":" + std::to_string(p));
    } else {
      for (int i = 0; i < d_resp.endpoints_size(); ++i)
        discovered_endpoints.push_back(d_resp.endpoints(i));
      std::cout << "Discovered " << discovered_endpoints.size() << " API nodes.\n";
    }
  }

  // --- LOGIN PHASE ---
  std::string jwt;
  {
    grpc::ChannelArguments login_args;
    if (!ca_cert.empty()) login_args.SetSslTargetNameOverride("kv-server");
    auto login_ch = grpc::CreateCustomChannel(
        "ipv4:" + discovered_endpoints[0], channel_creds, login_args);
    auto login_stub = kv::KVService::NewStub(login_ch);
    grpc::ClientContext ctx;
    kv::LoginRequest req;
    kv::LoginResponse resp;
    req.set_api_key("initial-pass");
    req.set_client_id("bench_v8");
    auto st = login_stub->Login(&ctx, req, &resp);
    if (!st.ok()) {
      std::cerr << "Login failed: " << st.error_message() << "\n";
      return 1;
    }
    jwt = resp.jwt_token();
    std::cout << "Login OK. Starting V8 Unary benchmark...\n";
  }

  // --- PER-THREAD DEDICATED STUB POOL ---
  // Every thread gets its own isolated gRPC channel → zero intra-channel mutex contention
  const int N_ENDPOINTS = (int)discovered_endpoints.size();
  std::vector<std::unique_ptr<kv::KVService::Stub>> stubs(threads);
  for (int t = 0; t < threads; ++t) {
    const std::string& addr = discovered_endpoints[t % N_ENDPOINTS];
    grpc::ChannelArguments args;
    if (!ca_cert.empty()) args.SetSslTargetNameOverride("kv-server");
    auto ch = grpc::CreateCustomChannel("ipv4:" + addr, channel_creds, args);
    stubs[t] = kv::KVService::NewStub(ch);
  }
  std::cout << "Created " << threads << " per-thread stubs across "
            << N_ENDPOINTS << " API nodes.\n";

  const long TOTAL_KEYS = 100000L;
  std::vector<std::string> all_keys(TOTAL_KEYS);
  for (long k = 0; k < TOTAL_KEYS; ++k)
    all_keys[k] = "key_" + std::to_string(k);

  std::string value(payload_bytes, 'y');
  std::atomic<long> total_ok{0};

  auto start = std::chrono::steady_clock::now();
  std::vector<std::thread> pool;
  for (int t = 0; t < threads; ++t) {
    pool.emplace_back([&, t]() {
      long ok = 0;
      unsigned int seed = t;
      auto *stub = stubs[t].get(); // Exclusive — never shared
      while (true) {
        auto now = std::chrono::steady_clock::now();
        if (std::chrono::duration_cast<std::chrono::seconds>(now - start).count() >= target_seconds)
          break;

        const std::string &key = all_keys[rand_r(&seed) % TOTAL_KEYS];

        grpc::ClientContext ctx;
        ctx.AddMetadata("authorization", jwt);
        kv::SingleRequest req;
        kv::SingleResponse resp;
        req.set_type(kv::PUT);
        req.set_key(key);
        req.set_value(value);

        auto st = stub->ExecuteSingle(&ctx, req, &resp);
        if (st.ok() && resp.success()) ++ok;
      }
      total_ok.fetch_add(ok, std::memory_order_relaxed);
    });
  }

  for (auto &th : pool) th.join();
  auto end = std::chrono::steady_clock::now();
  double elapsed = std::chrono::duration<double>(end - start).count();
  std::cout << "TPS: " << (long)(total_ok.load() / elapsed) << "\n";
  return 0;
}
