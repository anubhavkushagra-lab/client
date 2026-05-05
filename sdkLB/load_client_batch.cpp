/*
 * load_client_batch.cpp  —  High-Throughput Client-Side Batching Benchmark
 *
 * KEY DESIGN DECISIONS FOR MAXIMUM TPS:
 *
 * 1. SPREAD KEYS ACROSS ALL 8 SHARDS: We generate keys so that each of the
 *    8 API ports gets an equal share of traffic. No shard starvation.
 *
 * 2. LARGE BATCH SIZE (default 500): Amortises per-RPC overhead across
 *    many requests. Latency per-RPC goes up slightly but total throughput
 *    rockets.
 *
 * 3. MANY CHANNELS PER PORT (default 16): Each thread picks its own channel
 *    within its assigned port to eliminate gRPC-internal mutex contention.
 *
 * 4. THREAD → SHARD AFFINITY: Each thread is pinned to a single shard.
 *    It fills a single large batch and fires. No multi-shard routing per
 *    thread means the batch fills fast and RPC dispatch is tight.
 *
 * Usage:
 *   ./load_client_batch <THREADS> <SECONDS> [SERVER_IP] [PAYLOAD_BYTES]
 * [BATCH_SIZE]
 *
 * Examples:
 *   ./load_client_batch 400 30
 *   ./load_client_batch 400 30 192.168.0.109 64 500
 */
#include "kv.grpc.pb.h"

#include <atomic>
#include <chrono>
#include <fstream>
#include <grpcpp/grpcpp.h>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

// ── helpers
// ───────────────────────────────────────────────────────────────────
static std::string ReadFile(const std::string &path) {
  std::ifstream t(path);
  if (!t.is_open())
    return "";
  return std::string((std::istreambuf_iterator<char>(t)),
                     std::istreambuf_iterator<char>());
}

// ── constants
// ─────────────────────────────────────────────────────────────────
static constexpr int FIRST_PORT = 50063;
static constexpr int LAST_PORT = 50070;
static constexpr int N_PORTS = LAST_PORT - FIRST_PORT + 1; // 8
static constexpr int CHANNELS_PER_PORT =
    32; // independent channels per API node

// ── main
// ──────────────────────────────────────────────────────────────────────
int main(int argc, char **argv) {
  if (argc < 3) {
    std::cout << "Usage: ./load_client_batch <THREADS> <SECONDS> [SERVER_IP]"
                 " [PAYLOAD_BYTES] [BATCH_SIZE] [CLIENT_ID]\n"
              << "  e.g. ./load_client_batch 400 30 192.168.0.109 64 500 0\n";
    return 0;
  }

  const int threads = std::stoi(argv[1]);
  const int target_seconds = std::stoi(argv[2]);
  const std::string server_ip = (argc >= 4) ? argv[3] : "192.168.0.84";
  const int payload_bytes = (argc >= 5) ? std::stoi(argv[4]) : 64;
  const int client_id     = (argc >= 6) ? std::stoi(argv[5]) : 0;
  // Adaptive batch: fire at MAX_BATCH immediately, OR at MIN_BATCH after
  // deadline
  const int MIN_BATCH = 500;
  const int MAX_BATCH = 2000; // larger batch → fewer RPCs per thread
  // How long to wait (µs) before firing a partial batch once MIN_BATCH is
  // reached
  const int FLUSH_DEADLINE_US =
      500; // 0.5 ms — tighter deadline for lower latency

  // ── TLS / credentials ────────────────────────────────────────────────────
  std::string ca_cert = ReadFile("ca.crt");
  if (ca_cert.empty())
    ca_cert = ReadFile("../certs/ca.crt");
  if (ca_cert.empty())
    ca_cert = ReadFile("/home/devatha/Downloads/files/certs/ca.crt");
  if (ca_cert.empty())
    ca_cert = ReadFile("/home/devatha/Downloads/files/ca.crt");

  grpc::SslCredentialsOptions ssl_opts;
  ssl_opts.pem_root_certs = ca_cert;
  auto channel_creds = ca_cert.empty() ? grpc::InsecureChannelCredentials()
                                       : grpc::SslCredentials(ssl_opts);

  // ── Login (once) ─────────────────────────────────────────────────────────
  grpc::ChannelArguments login_args;
  if (!ca_cert.empty())
    login_args.SetSslTargetNameOverride("kv-server");

  auto login_ch = grpc::CreateCustomChannel("ipv4:" + server_ip + ":" +
                                                std::to_string(FIRST_PORT),
                                            channel_creds, login_args);
  auto login_stub = kv::KVService::NewStub(login_ch);

  std::string jwt;
  {
    grpc::ClientContext ctx;
    kv::LoginRequest req;
    kv::LoginResponse resp;
    req.set_api_key("initial-pass");
    req.set_client_id("batch_bench");
    auto st = login_stub->Login(&ctx, req, &resp);
    if (!st.ok() || resp.jwt_token().empty()) {
      std::cerr << "Login FAILED: " << st.error_message() << "\n";
      return 1;
    }
    jwt = resp.jwt_token();
    std::cout << "Login OK. Starting HIGH-THROUGHPUT batch benchmark...\n"
              << "  threads=" << threads << "  seconds=" << target_seconds
              << "  payload=" << payload_bytes << "B"
              << "  min_batch=" << MIN_BATCH << "  max_batch=" << MAX_BATCH
              << "  flush_deadline=" << FLUSH_DEADLINE_US << "µs\n";
  }

  // ── Stub pool: N_PORTS × CHANNELS_PER_PORT ───────────────────────────────
  // Layout: stubs[port_idx * CHANNELS_PER_PORT + chan_idx]
  std::vector<std::unique_ptr<kv::KVService::Stub>> stubs;
  stubs.reserve(N_PORTS * CHANNELS_PER_PORT);

  for (int p = FIRST_PORT; p <= LAST_PORT; ++p) {
    for (int c = 0; c < CHANNELS_PER_PORT; ++c) {
      grpc::ChannelArguments args;
      args.SetMaxReceiveMessageSize(-1);
      args.SetMaxSendMessageSize(-1);
      args.SetInt(GRPC_ARG_USE_LOCAL_SUBCHANNEL_POOL, 1);
      args.SetInt(GRPC_ARG_HTTP2_MAX_PINGS_WITHOUT_DATA, 0);
      args.SetInt(GRPC_ARG_KEEPALIVE_TIME_MS, 10000);
      if (!ca_cert.empty())
        args.SetSslTargetNameOverride("kv-server");

      auto ch = grpc::CreateCustomChannel(
          "ipv4:" + server_ip + ":" + std::to_string(p), channel_creds, args);
      stubs.push_back(kv::KVService::NewStub(std::move(ch)));
    }
  }

  // ── Key space: GUARANTEED coverage of all shards ─────────────────────────
  // Generate keys_per_shard keys whose hash % N_PORTS == shard index,
  // so every API node gets equal traffic.
  const int keys_per_shard = 5000000;
  // all_shard_keys[shard][key_idx]
  std::vector<std::vector<std::string>> shard_keys(N_PORTS);
  {
    for (int s = 0; s < N_PORTS; ++s)
      shard_keys[s].reserve(keys_per_shard);

    std::vector<int> found(N_PORTS, 0);
    for (long k = 0;; ++k) {
      char buf[40];
      int len = std::snprintf(buf, sizeof(buf), "k_%ld", k);
      std::string key(buf, len);
      int shard = static_cast<int>(std::hash<std::string>{}(key) % N_PORTS);
      if (found[shard] < keys_per_shard) {
        shard_keys[shard].push_back(std::move(key));
        ++found[shard];
      }
      bool done = true;
      for (int s = 0; s < N_PORTS; ++s)
        if (found[s] < keys_per_shard) {
          done = false;
          break;
        }
      if (done)
        break;
    }
  }

  const std::string value(payload_bytes, 'x');

  // ── Benchmark ─────────────────────────────────────────────────────────────
  std::atomic<long> total_ok{0};
  std::atomic<long> total_fail{0};

  auto start = std::chrono::steady_clock::now();
  std::vector<std::thread> pool;
  pool.reserve(threads);

  for (int t = 0; t < threads; ++t) {
    pool.emplace_back([&, t]() {
      long ok = 0, fail = 0;
      unsigned int seed =
          static_cast<unsigned int>(t) +
          std::chrono::system_clock::now().time_since_epoch().count();

      // SHARD AFFINITY: each thread is permanently assigned to one shard
      // so its batch fills up as fast as possible
      const int my_shard = t % N_PORTS;
      const auto &my_keys = shard_keys[my_shard];
      
      // ISOLATION: Divide keys perfectly among threads across MULTIPLE CLIENTS
      const int MAX_CLIENTS = 4;
      const int threads_per_shard = threads / N_PORTS;
      const int my_thread_idx = t / N_PORTS;
      const int total_threads_per_shard = threads_per_shard * MAX_CLIENTS;
      
      const int key_count_per_thread = my_keys.size() / total_threads_per_shard;
      const int global_thread_idx = (client_id * threads_per_shard) + my_thread_idx;
      const int my_key_offset = global_thread_idx * key_count_per_thread;

      // Pick a dedicated channel within this shard (avoids sharing)
      const int chan_idx = (t / N_PORTS) % CHANNELS_PER_PORT;
      const int stub_idx = my_shard * CHANNELS_PER_PORT + chan_idx;
      auto *stub = stubs[stub_idx].get();

      // Pre-allocate the batch request once and reuse it
      kv::BatchRequest batch_req;
      kv::BatchResponse batch_resp;
      batch_req.mutable_requests()->Reserve(MAX_BATCH);

      using clock = std::chrono::steady_clock;
      using us = std::chrono::microseconds;
      const auto deadline_dur = us(FLUSH_DEADLINE_US);

      // Helper: send current batch_req (whatever size), update ok/fail
      auto fire = [&](int count) {
        grpc::ClientContext ctx;
        ctx.AddMetadata("authorization", jwt);
        batch_resp.Clear();
        auto st = stub->ExecuteBatch(&ctx, batch_req, &batch_resp);
        if (st.ok()) {
          long ok_cnt = 0;
          for (int i = 0; i < batch_resp.responses_size(); ++i) {
            if (batch_resp.responses(i).success()) {
              ++ok_cnt;
            } else {
              static std::atomic<bool> printed{false};
              bool expected = false;
              if (printed.compare_exchange_strong(expected, true)) {
                  std::cerr << "\n[CRITICAL FAILURE REASON]: " << batch_resp.responses(i).value() << "\n\n";
              }
            }
          }
          ok += ok_cnt;
          fail += (count - ok_cnt);
        } else {
          static std::atomic<bool> printed{false};
          bool expected = false;
          if (printed.compare_exchange_strong(expected, true)) {
              std::cerr << "\n[CRITICAL GRPC ERROR]: " << st.error_message() << "\n\n";
          }
          fail += count;
        }
      };

      long j = 0;
      while (true) {
        // Benchmark wall-clock check (once per dispatch cycle)
        {
          auto now = clock::now();
          if (std::chrono::duration_cast<std::chrono::seconds>(now - start)
                  .count() >= target_seconds)
            break;
        }

        // ── Adaptive fill loop ────────────────────────────────────────
        batch_req.Clear();
        int count = 0;
        auto batch_start = clock::now(); // deadline starts when first req added

        while (count < MAX_BATCH) {
          // Add one request from this thread's strictly isolated pool
          kv::SingleRequest *req = batch_req.add_requests();
          req->set_type(kv::PUT);
          req->set_key(my_keys[my_key_offset + (rand_r(&seed) % key_count_per_thread)]);
          req->set_value(value);
          ++count;

          // At MAX_BATCH → fire immediately (hard cap)
          if (count >= MAX_BATCH)
            break;

          // At MIN_BATCH → check if deadline has elapsed
          if (count >= MIN_BATCH) {
            auto elapsed_us =
                std::chrono::duration_cast<us>(clock::now() - batch_start);
            if (elapsed_us >= deadline_dur)
              break; // flush early
          }
        }

        fire(count);
        ++j;
      }

      total_ok.fetch_add(ok, std::memory_order_relaxed);
      total_fail.fetch_add(fail, std::memory_order_relaxed);
    });
  }

  for (auto &th : pool)
    th.join();

  auto end = std::chrono::steady_clock::now();
  double elapsed = std::chrono::duration<double>(end - start).count();
  long ok_val = total_ok.load();
  double rps = static_cast<double>(ok_val) / elapsed;

  std::cout << "\n--- BATCH Benchmark Results ---\n"
            << "  Server IP:    " << server_ip << "\n"
            << "  Threads:      " << threads << "\n"
            << "  Min batch:    " << MIN_BATCH << "\n"
            << "  Max batch:    " << MAX_BATCH << "\n"
            << "  Successful:   " << ok_val << "\n"
            << "  Failed:       " << total_fail.load() << "\n"
            << "  Elapsed:      " << elapsed << " s\n"
            << "  Throughput:   " << static_cast<long>(rps) << " req/s\n"
            << "-------------------------------\n";
  return 0;
}
