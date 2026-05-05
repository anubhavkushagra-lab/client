#include "kv.grpc.pb.h"
#include <grpcpp/grpcpp.h>
#include <iostream>
#include <memory>
#include <string>
#include <sstream>
#include <cstdlib>
#include <vector>
#include <atomic>
#include <thread>
#include <mutex>
#include <condition_variable>

using grpc::CallbackServerContext;
using grpc::ServerUnaryReactor;
using grpc::Status;
using kv::KVService;

struct PendingSingle {
  const kv::SingleRequest* req;
  kv::SingleResponse* resp;
  ServerUnaryReactor* reactor;
};

struct PendingBatch {
  const kv::BatchRequest* req;
  kv::BatchResponse* resp;
  ServerUnaryReactor* reactor;
};

class ApiNodeServiceImpl final : public KVService::CallbackService {
  std::unique_ptr<KVService::Stub> god_stub_;
  
  std::mutex mu_;
  std::condition_variable cv_;
  std::vector<PendingSingle> single_queue_;
  std::vector<PendingBatch> batch_queue_;
  bool stop_{false};
  std::thread dispatcher_;

public:
  ApiNodeServiceImpl() {
    std::string sock = "unix:///tmp/kv_god.sock";
    grpc::ChannelArguments args;
    args.SetMaxReceiveMessageSize(-1);
    args.SetMaxSendMessageSize(-1);
    god_stub_ = KVService::NewStub(grpc::CreateCustomChannel(sock, grpc::InsecureChannelCredentials(), args));

    single_queue_.reserve(16384);
    batch_queue_.reserve(1024);

    dispatcher_ = std::thread(&ApiNodeServiceImpl::dispatcher_loop, this);
    std::cout << ">>> API GATEWAY connected to God Node at /tmp/kv_god.sock (Zero-Wait Batching)\n";
  }

  ~ApiNodeServiceImpl() override {
    {
      std::lock_guard<std::mutex> lk(mu_);
      stop_ = true;
    }
    cv_.notify_all();
    if (dispatcher_.joinable()) dispatcher_.join();
  }

  ServerUnaryReactor* ExecuteSingle(CallbackServerContext* context,
                                    const kv::SingleRequest* req,
                                    kv::SingleResponse* resp) override {
    auto* reactor = context->DefaultReactor();
    {
      std::lock_guard<std::mutex> lk(mu_);
      single_queue_.push_back({req, resp, reactor});
    }
    cv_.notify_one();
    return reactor;
  }

  ServerUnaryReactor* ExecuteBatch(CallbackServerContext* context,
                                   const kv::BatchRequest* req,
                                   kv::BatchResponse* resp) override {
    auto* reactor = context->DefaultReactor();
    {
      std::lock_guard<std::mutex> lk(mu_);
      batch_queue_.push_back({req, resp, reactor});
    }
    cv_.notify_one();
    return reactor;
  }

  ServerUnaryReactor* Scan(CallbackServerContext* context,
                           const kv::ScanRequest* req,
                           kv::ScanResponse* resp) override {
    auto* reactor = context->DefaultReactor();
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::milliseconds(30000));
    Status s = god_stub_->Scan(&ctx, *req, resp);
    reactor->Finish(s);
    return reactor;
  }

  ServerUnaryReactor* GetLiveNodes(CallbackServerContext* context,
                                   const kv::Empty* req,
                                   kv::NodeList* resp) override {
    auto* reactor = context->DefaultReactor();
    const char* env = std::getenv("KV_PEER_ENDPOINTS");
    if (env && *env) {
      std::string endpoints_str(env);
      std::istringstream ss(endpoints_str);
      std::string token;
      while (std::getline(ss, token, ',')) if (!token.empty()) resp->add_endpoints(token);
    }
    reactor->Finish(Status::OK);
    return reactor;
  }

  ServerUnaryReactor* Register(CallbackServerContext* context,
                               const kv::RegisterRequest* req,
                               kv::RegisterResponse* resp) override {
    auto* reactor = context->DefaultReactor();
    resp->set_success(true);
    resp->set_api_key("dummy_key");
    resp->set_jwt_token("dummy_jwt");
    reactor->Finish(Status::OK);
    return reactor;
  }

  ServerUnaryReactor* Login(CallbackServerContext* context,
                            const kv::LoginRequest* req,
                            kv::LoginResponse* resp) override {
    auto* reactor = context->DefaultReactor();
    resp->set_success(true);
    resp->set_jwt_token("dummy_jwt");
    reactor->Finish(Status::OK);
    return reactor;
  }

private:
  void dispatcher_loop() {
    std::vector<PendingSingle> s_local;
    std::vector<PendingBatch> b_local;
    s_local.reserve(16384);
    b_local.reserve(1024);

    while (true) {
      {
        std::unique_lock<std::mutex> lk(mu_);
        if (stop_) return;
        
        // Zero-Wait Logic: If queue is empty, wait for ANY 1 item.
        // If there's 1 item, or 10,000 items, take EVERYTHING instantly and flush it! Wait time = 0.
        cv_.wait(lk, [&]{ return !single_queue_.empty() || !batch_queue_.empty() || stop_; });
        if (stop_) return;

        s_local.swap(single_queue_);
        b_local.swap(batch_queue_);
      }

      int total_requests = 0;
      kv::BatchRequest mega_batch;
      std::vector<int> b_offsets;

      // Pack singles into the mega-batch
      for (const auto& pr : s_local) {
        *mega_batch.add_requests() = *pr.req;
        total_requests++;
      }

      // Pack batches into the mega-batch
      for (const auto& pb : b_local) {
        b_offsets.push_back(total_requests);
        for (int i = 0; i < pb.req->requests_size(); ++i) {
          *mega_batch.add_requests() = pb.req->requests(i);
        }
        total_requests += pb.req->requests_size();
      }

      if (total_requests > 0) {
        grpc::ClientContext ctx;
        kv::BatchResponse mega_resp;
        
        // Single internal network call wrapping hundreds/thousands of client requests
        Status s = god_stub_->ExecuteBatch(&ctx, mega_batch, &mega_resp);

        // Distribute the responses back to the original client requests cleanly
        if (s.ok()) {
          for (size_t i = 0; i < s_local.size(); ++i) {
            if (i < (size_t)mega_resp.responses_size()) {
              *s_local[i].resp = mega_resp.responses(i);
            } else {
              s_local[i].resp->set_success(false);
            }
            s_local[i].reactor->Finish(Status::OK);
          }
        } else {
          for (auto& pr : s_local) {
            pr.resp->set_success(false);
            pr.reactor->Finish(Status::OK);
          }
        }

        for (size_t b = 0; b < b_local.size(); ++b) {
          auto& pb = b_local[b];
          if (s.ok()) {
            int off = b_offsets[b];
            for (int i = 0; i < pb.req->requests_size(); ++i) {
              if (off + i < mega_resp.responses_size()) {
                *pb.resp->add_responses() = mega_resp.responses(off + i);
              }
            }
            pb.reactor->Finish(Status::OK);
          } else {
            pb.reactor->Finish(Status(s.error_code(), s.error_message()));
          }
        }
      }

      s_local.clear();
      b_local.clear();
    }
  }
};

int main(int argc, char** argv) {
  if (argc < 2) {
    std::cerr << "Usage: ./api_node <PORT>\n";
    return 1;
  }
  std::string port_str = argv[1];
  ApiNodeServiceImpl service;

  grpc::ServerBuilder builder;
  builder.SetMaxReceiveMessageSize(-1);
  builder.SetMaxSendMessageSize(-1);
  builder.AddListeningPort("0.0.0.0:" + port_str, grpc::InsecureServerCredentials());
  builder.RegisterService(&service);

  auto server = builder.BuildAndStart();
  server->Wait();
  return 0;
}
