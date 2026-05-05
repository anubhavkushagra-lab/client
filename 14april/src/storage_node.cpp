#include "kv.grpc.pb.h"
#include <rocksdb/db.h>
#include <rocksdb/options.h>
#include <grpcpp/grpcpp.h>
#include <iostream>
#include <memory>
#include <string>
#include <thread>

using grpc::CallbackServerContext;
using grpc::ServerUnaryReactor;
using grpc::Status;
using kv::KVService;

class StorageServiceImpl final : public KVService::CallbackService {
  rocksdb::DB* db_;

public:
  StorageServiceImpl() {
    rocksdb::Options options;
    options.create_if_missing = true;
    
    // GOD NODE ARCHITECTURE: Maximize Concurrency
    options.IncreaseParallelism(std::thread::hardware_concurrency());
    options.allow_concurrent_memtable_write = true;
    options.enable_pipelined_write = true;
    options.max_background_jobs = std::thread::hardware_concurrency();
    options.max_write_buffer_number = 8;
    options.write_buffer_size = 128 * 1024 * 1024; // 128MB memtable

    rocksdb::Status s = rocksdb::DB::Open(options, "/tmp/kv_god_db", &db_);
    if (!s.ok()) {
      std::cerr << "Fatal: Could not open RocksDB: " << s.ToString() << "\n";
      std::exit(1);
    }
    std::cout << ">>> STORAGE NODE: Opened single God DB at /tmp/kv_god_db (Pipelined + Concurrent Memtable)\n";
  }

  ~StorageServiceImpl() override {
    delete db_;
  }

  ServerUnaryReactor* ExecuteSingle(CallbackServerContext* context,
                                    const kv::SingleRequest* req,
                                    kv::SingleResponse* resp) override {
    auto* reactor = context->DefaultReactor();
    
    if (req->type() == kv::PUT) {
      rocksdb::Status s = db_->Put(rocksdb::WriteOptions(), req->key(), req->value());
      resp->set_success(s.ok());
      if (!s.ok()) resp->set_value(s.ToString());
    } else if (req->type() == kv::GET) {
      std::string value;
      rocksdb::Status s = db_->Get(rocksdb::ReadOptions(), req->key(), &value);
      if (s.ok()) {
        resp->set_success(true);
        resp->set_value(value);
      } else if (s.IsNotFound()) {
        resp->set_success(false);
        resp->set_value("NOT_FOUND");
      } else {
        resp->set_success(false);
        resp->set_value(s.ToString());
      }
    } else if (req->type() == kv::DELETE) {
      rocksdb::Status s = db_->Delete(rocksdb::WriteOptions(), req->key());
      resp->set_success(s.ok());
    }
    
    reactor->Finish(Status::OK);
    return reactor;
  }

  ServerUnaryReactor* ExecuteBatch(CallbackServerContext* context,
                                   const kv::BatchRequest* req,
                                   kv::BatchResponse* resp) override {
    auto* reactor = context->DefaultReactor();

    // Collect all writes in a RocksDB WriteBatch for atomic insertion
    rocksdb::WriteBatch batch;
    std::vector<int> get_indices;
    
    for (int i = 0; i < req->requests_size(); ++i) {
      const auto& sr = req->requests(i);
      kv::SingleResponse* r = resp->add_responses();
      if (sr.type() == kv::PUT) {
        batch.Put(sr.key(), sr.value());
        r->set_success(true); // Assuming atomic commit will succeed
      } else if (sr.type() == kv::DELETE) {
        batch.Delete(sr.key());
        r->set_success(true);
      } else /* GET */ {
        get_indices.push_back(i);
      }
    }

    // Execute atomic batch
    if (batch.Count() > 0) {
      rocksdb::WriteOptions wopts;
      rocksdb::Status s = db_->Write(wopts, &batch);
      if (!s.ok()) {
        // If the batch failed, mark all writes as failed
        for (int i = 0; i < req->requests_size(); ++i) {
          if (req->requests(i).type() != kv::GET) {
            resp->mutable_responses(i)->set_success(false);
          }
        }
      }
    }

    // Process GETs
    for (int i : get_indices) {
      const auto& sr = req->requests(i);
      std::string val;
      rocksdb::Status s = db_->Get(rocksdb::ReadOptions(), sr.key(), &val);
      auto* rout = resp->mutable_responses(i);
      if (s.ok()) {
        rout->set_success(true);
        rout->set_value(val);
      } else {
        rout->set_success(false);
        if (s.IsNotFound()) rout->set_value("NOT_FOUND");
      }
    }

    reactor->Finish(Status::OK);
    return reactor;
  }

  ServerUnaryReactor* Scan(CallbackServerContext* context,
                           const kv::ScanRequest* req,
                           kv::ScanResponse* resp) override {
    auto* reactor = context->DefaultReactor();
    rocksdb::ReadOptions ropts;
    auto* iter = db_->NewIterator(ropts);
    
    int limit = req->limit() > 0 ? req->limit() : 100;
    int count = 0;
    
    for (iter->Seek(req->prefix()); iter->Valid() && count < limit; iter->Next()) {
      if (!iter->key().starts_with(req->prefix())) break;
      resp->add_keys(iter->key().ToString());
      count++;
    }
    
    delete iter;
    resp->set_success(true);
    reactor->Finish(Status::OK);
    return reactor;
  }
};

int main(int argc, char** argv) {
  std::string sock = "unix:///tmp/kv_god.sock";
  StorageServiceImpl service;

  grpc::ServerBuilder builder;
  builder.SetMaxReceiveMessageSize(-1);
  builder.SetMaxSendMessageSize(-1);
  builder.AddListeningPort(sock, grpc::InsecureServerCredentials());
  builder.RegisterService(&service);

  auto server = builder.BuildAndStart();
  std::cout << ">>> Storage Server listening on " << sock << "...\n";
  server->Wait();
  return 0;
}
