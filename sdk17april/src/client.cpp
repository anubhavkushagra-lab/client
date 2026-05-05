#include "kv_sdk/client.h"
#include "kv.grpc.pb.h"

#include <grpcpp/grpcpp.h>
#include <openssl/evp.h>
#include <openssl/rand.h>
#include <fstream>
#include <iostream>
#include <thread>
#include <atomic>
#include <mutex>
#include <vector>
#include <cstring>
#include <stdexcept>

namespace kv {

static constexpr int GCM_IV_LEN = 12;
static constexpr int GCM_TAG_LEN = 16;

// ── Helpers ──────────────────────────────────────────────────────────────────
static std::string ReadFile(const std::string& path) {
    if (path.empty()) return "";
    std::ifstream t(path);
    if (!t.is_open()) return "";
    return std::string((std::istreambuf_iterator<char>(t)),
                        std::istreambuf_iterator<char>());
}

// ── Zero-Knowledge Encryption (AES-256-GCM) ─────────────────────────────────
static std::string aes_gcm_encrypt(const std::string& plaintext, const std::string& key) {
    if (key.length() != 32 || plaintext.empty()) return plaintext;

    unsigned char iv[GCM_IV_LEN];
    RAND_bytes(iv, GCM_IV_LEN);

    EVP_CIPHER_CTX *ctx = EVP_CIPHER_CTX_new();
    EVP_EncryptInit_ex(ctx, EVP_aes_256_gcm(), NULL, NULL, NULL);
    EVP_EncryptInit_ex(ctx, NULL, NULL, (const unsigned char*)key.data(), iv);

    std::vector<unsigned char> ciphertext(plaintext.length());
    int len;
    EVP_EncryptUpdate(ctx, ciphertext.data(), &len, (const unsigned char*)plaintext.data(), plaintext.length());
    int ciphertext_len = len;

    EVP_EncryptFinal_ex(ctx, ciphertext.data() + len, &len);
    ciphertext_len += len;

    unsigned char tag[GCM_TAG_LEN];
    EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_GCM_GET_TAG, GCM_TAG_LEN, tag);

    EVP_CIPHER_CTX_free(ctx);

    // Format: [IV (12)][TAG (16)][CIPHERTEXT]
    std::string result;
    result.reserve(GCM_IV_LEN + GCM_TAG_LEN + ciphertext_len);
    result.append((char*)iv, GCM_IV_LEN);
    result.append((char*)tag, GCM_TAG_LEN);
    result.append((char*)ciphertext.data(), ciphertext_len);
    
    // Base64 Encode to satisfy protobuf UTF-8 string constraints
    std::vector<unsigned char> b64_out(((result.size() + 2) / 3) * 4 + 1);
    int b64_len = EVP_EncodeBlock(b64_out.data(), (const unsigned char*)result.data(), result.size());
    return std::string((char*)b64_out.data(), b64_len);
}

static std::string aes_gcm_decrypt(const std::string& b64_encrypted, const std::string& key) {
    if (key.length() != 32 || b64_encrypted.empty()) return b64_encrypted;

    // Base64 Decode
    std::vector<unsigned char> raw_encrypted(b64_encrypted.size());
    int raw_len = EVP_DecodeBlock(raw_encrypted.data(), (const unsigned char*)b64_encrypted.data(), b64_encrypted.size());
    
    // OpenSSL DecodeBlock padding fix
    while (raw_len > 0 && b64_encrypted[b64_encrypted.size() - 1] == '=') {
        if (b64_encrypted.size() > 1 && b64_encrypted[b64_encrypted.size() - 2] == '=') raw_len -= 2;
        else raw_len -= 1;
        break;
    }
    
    std::string encrypted((char*)raw_encrypted.data(), raw_len);

    if (encrypted.length() < (GCM_IV_LEN + GCM_TAG_LEN)) return b64_encrypted;

    const unsigned char* iv = (const unsigned char*)encrypted.data();
    unsigned char tag[GCM_TAG_LEN];
    std::memcpy(tag, encrypted.data() + GCM_IV_LEN, GCM_TAG_LEN);
    
    const unsigned char* ciphertext = (const unsigned char*)encrypted.data() + GCM_IV_LEN + GCM_TAG_LEN;
    int ciphertext_len = encrypted.length() - GCM_IV_LEN - GCM_TAG_LEN;

    EVP_CIPHER_CTX *ctx = EVP_CIPHER_CTX_new();
    EVP_DecryptInit_ex(ctx, EVP_aes_256_gcm(), NULL, NULL, NULL);
    EVP_DecryptInit_ex(ctx, NULL, NULL, (const unsigned char*)key.data(), iv);

    std::vector<unsigned char> plaintext(ciphertext_len);
    int len;
    EVP_DecryptUpdate(ctx, plaintext.data(), &len, ciphertext, ciphertext_len);
    int plaintext_len = len;

    EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_GCM_SET_TAG, GCM_TAG_LEN, tag);
    int ret = EVP_DecryptFinal_ex(ctx, plaintext.data() + len, &len);
    
    EVP_CIPHER_CTX_free(ctx);

    if (ret <= 0) {
        return "ERROR_DECRYPTION_FAILED_OR_TAMPERED";
    }

    plaintext_len += len;
    return std::string((char*)plaintext.data(), plaintext_len);
}

// ── Private Pipeline Implementation ─────────────────────────────────────────
class KVClientImpl; // Forward declaration

class PipelineImpl {
public:
    PipelineImpl(std::vector<std::vector<std::unique_ptr<kv::KVService::Stub>>>& stubs, 
                 int shards, int channels_per_shard, std::string& jwt, std::mutex& jwt_mu,
                 const std::string& master_key, KVClientImpl* parent)
    : stubs_(stubs), shards_(shards), channels_per_shard_(channels_per_shard), 
      jwt_ref_(jwt), jwt_mu_(jwt_mu), master_key_(master_key), parent_(parent) {
        shard_reqs_.resize(shards_);
    }

    void add(kv::OpType type, const std::string& key, const std::string& value = "") {
        int target_shard = std::hash<std::string>{}(key) % shards_;
        
        kv::SingleRequest req;
        req.set_type(type);
        req.set_key(key);
        if(!value.empty()) {
            if(type == kv::PUT && !master_key_.empty()) {
                req.set_value(aes_gcm_encrypt(value, master_key_));
            } else {
                req.set_value(value);
            }
        }

        shard_reqs_[target_shard].push_back(req);
    }

    std::vector<Result> execute();

private:
    std::vector<std::vector<std::unique_ptr<kv::KVService::Stub>>>& stubs_;
    int shards_;
    int channels_per_shard_;
    std::string& jwt_ref_;
    std::mutex& jwt_mu_;
    std::string master_key_;
    KVClientImpl* parent_;
    std::vector<std::vector<kv::SingleRequest>> shard_reqs_;
};

// ── Pipeline Public Wrappers ────────────────────────────────────────────────
Pipeline::Pipeline(std::unique_ptr<PipelineImpl> impl) : pimpl_(std::move(impl)) {}
Pipeline::~Pipeline() = default;
Pipeline::Pipeline(Pipeline&&) noexcept = default;
Pipeline& Pipeline::operator=(Pipeline&&) noexcept = default;

void Pipeline::put(const std::string& key, const std::string& value) { pimpl_->add(kv::PUT, key, value); }
void Pipeline::get(const std::string& key) { pimpl_->add(kv::GET, key); }
void Pipeline::del(const std::string& key) { pimpl_->add(kv::DELETE, key); }
std::vector<Result> Pipeline::execute() { return pimpl_->execute(); }


// ── KVClient Implementation ─────────────────────────────────────────────────
class KVClientImpl {
public:
    KVClientImpl(const ClientOptions& opts) : opts_(opts) {
        stubs_.resize(opts_.num_shards);
    }

    bool connect() {
        std::string ca_cert = ReadFile(opts_.ca_cert_path);
        
        grpc::SslCredentialsOptions ssl_opts;
        ssl_opts.pem_root_certs = ca_cert;
        
        if(!opts_.tls_cert_path.empty() && !opts_.tls_key_path.empty()) {
            ssl_opts.pem_cert_chain = ReadFile(opts_.tls_cert_path);
            ssl_opts.pem_private_key = ReadFile(opts_.tls_key_path);
        }

        auto channel_creds = ca_cert.empty() ? grpc::InsecureChannelCredentials()
                                             : grpc::SslCredentials(ssl_opts);

        grpc::ChannelArguments login_args;
        if (!ca_cert.empty()) login_args.SetSslTargetNameOverride("kv-server");

        auto login_ch = grpc::CreateCustomChannel(
            "ipv4:" + opts_.server_ip + ":" + std::to_string(opts_.start_port),
            channel_creds, login_args);
        auto login_stub = kv::KVService::NewStub(login_ch);

        // If a JWT is directly provided (from register_account), skip Login entirely
        {
            std::lock_guard<std::mutex> lock(jwt_mu_);
            if (!opts_.api_key.empty() && opts_.api_key.size() > 100) {
                // api_key field is being used to pass a JWT directly (>100 chars = JWT)
                jwt_ = opts_.api_key;
            }
        }

        // Only call Login if we don't already have a JWT
        {
            std::lock_guard<std::mutex> lock(jwt_mu_);
            if (jwt_.empty()) {
                grpc::ClientContext ctx;
                kv::LoginRequest req;
                kv::LoginResponse resp;
                req.set_api_key(opts_.api_key);
                auto st = login_stub->Login(&ctx, req, &resp);
                if (!st.ok() || resp.jwt_token().empty()) {
                    std::cerr << "KVClient Connect failed: " << st.error_message() << std::endl;
                    return false;
                }
                jwt_ = resp.jwt_token();
            }
        }

        // Only build stubs if they don't exist (Initial connection)
        if (stubs_[0].empty()) {
            for(int s = 0; s < opts_.num_shards; ++s) {
                int port = opts_.start_port + s;
                for(int c = 0; c < opts_.channels_per_shard; ++c) {
                    grpc::ChannelArguments args;
                    args.SetInt(GRPC_ARG_USE_LOCAL_SUBCHANNEL_POOL, 1);
                    if (!ca_cert.empty()) args.SetSslTargetNameOverride("kv-server");
                    
                    auto ch = grpc::CreateCustomChannel(
                        "ipv4:" + opts_.server_ip + ":" + std::to_string(port),
                        channel_creds, args);
                    stubs_[s].push_back(kv::KVService::NewStub(std::move(ch)));
                }
            }
        }
        return true;
    }

    std::string register_account(const std::string& client_id) {
        grpc::SslCredentialsOptions ssl_opts;
        std::string ca_cert = ReadFile(opts_.ca_cert_path);
        ssl_opts.pem_root_certs = ca_cert;
        auto channel_creds = ca_cert.empty() ? grpc::InsecureChannelCredentials()
                                             : grpc::SslCredentials(ssl_opts);

        grpc::ChannelArguments args;
        if (!ca_cert.empty()) args.SetSslTargetNameOverride("kv-server");

        auto ch = grpc::CreateCustomChannel(
            "ipv4:" + opts_.server_ip + ":" + std::to_string(opts_.start_port),
            channel_creds, args);
        auto stub = kv::KVService::NewStub(ch);

        grpc::ClientContext ctx;
        kv::RegisterRequest req;
        kv::RegisterResponse resp;
        req.set_client_id(client_id);

        auto st = stub->Register(&ctx, req, &resp);
        
        if (!st.ok() || !resp.success()) {
            std::cerr << "Registration failed: " << (st.ok() ? resp.error_message() : st.error_message()) << "\n";
            return "";
        }
        // Return the permanent JWT directly — client can use this instead of api_key
        return resp.jwt_token().empty() ? resp.api_key() : resp.jwt_token();
    }

    Result execute_single(kv::OpType type, const std::string& key, const std::string& value = "", bool is_retry = false) {
        int target_shard = std::hash<std::string>{}(key) % opts_.num_shards;
        int chan_idx = rr_channel_.fetch_add(1, std::memory_order_relaxed) % opts_.channels_per_shard;
        auto* stub = stubs_[target_shard][chan_idx].get();

        kv::SingleRequest req;
        req.set_type(type);
        req.set_key(key);
        if(!value.empty()) {
            if(type == kv::PUT && !opts_.master_encryption_key.empty()) {
                req.set_value(aes_gcm_encrypt(value, opts_.master_encryption_key));
            } else {
                req.set_value(value);
            }
        }

        kv::SingleResponse resp;
        grpc::ClientContext ctx;
        {
            std::lock_guard<std::mutex> lock(jwt_mu_);
            ctx.AddMetadata("authorization", jwt_);
        }

        grpc::Status st = stub->ExecuteSingle(&ctx, req, &resp);
        
        // Auto-Refresh Logic
        if (st.error_code() == grpc::StatusCode::UNAUTHENTICATED && !is_retry) {
            if (connect()) {
                return execute_single(type, key, value, true);
            }
        }

        if(!st.ok()) return {false, st.error_message()};
        
        std::string final_val = resp.value();
        if(resp.success() && type == kv::GET && !opts_.master_encryption_key.empty() && !final_val.empty()) {
            final_val = aes_gcm_decrypt(final_val, opts_.master_encryption_key);
        }
        return {resp.success(), final_val};
    }

    Pipeline pipeline() {
        return Pipeline(std::make_unique<PipelineImpl>(stubs_, opts_.num_shards, opts_.channels_per_shard, jwt_, jwt_mu_, opts_.master_encryption_key, this));
    }

private:
    friend class PipelineImpl;
    ClientOptions opts_;
    std::string jwt_;
    std::mutex jwt_mu_; 
    std::vector<std::vector<std::unique_ptr<kv::KVService::Stub>>> stubs_;
    std::atomic<int> rr_channel_{0};
};

// ── Pipeline Implementation (Moved after KVClientImpl) ──────────────────────
std::vector<Result> PipelineImpl::execute() {
    bool retried = false;
retry_label:
    std::vector<Result> final_results;
    std::vector<std::thread> workers;
    std::vector<std::vector<Result>> shard_results(shards_);
    std::atomic<bool> unauth_found{false};

    static std::atomic<int> rr_channel_{0};

    for (int i = 0; i < shards_; ++i) {
        if (shard_reqs_[i].empty()) continue;

        workers.emplace_back([this, i, &shard_results, &unauth_found]() {
            kv::BatchRequest batch_req;
            for (const auto& req : shard_reqs_[i]) {
                *batch_req.add_requests() = req;
            }

            kv::BatchResponse batch_resp;
            grpc::ClientContext ctx;
            {
                std::lock_guard<std::mutex> lock(jwt_mu_);
                ctx.AddMetadata("authorization", jwt_ref_);
            }
            
            int chan_idx = rr_channel_.fetch_add(1, std::memory_order_relaxed) % channels_per_shard_;
            auto* stub = stubs_[i][chan_idx].get();

            grpc::Status s = stub->ExecuteBatch(&ctx, batch_req, &batch_resp);
            
            std::vector<Result> res;
            if (s.ok()) {
                for(int j=0; j < batch_resp.responses_size(); ++j) {
                    std::string val = batch_resp.responses(j).value();
                    if(batch_resp.responses(j).success() && !master_key_.empty() && !val.empty()) {
                        val = aes_gcm_decrypt(val, master_key_);
                    }
                    res.push_back({batch_resp.responses(j).success(), val});
                }
            } else {
                if (s.error_code() == grpc::StatusCode::UNAUTHENTICATED) unauth_found = true;
                for(size_t j=0; j < shard_reqs_[i].size(); ++j) {
                    res.push_back({false, s.error_message()});
                }
            }
            shard_results[i] = std::move(res);
        });
    }

    for (auto& w : workers) { w.join(); }

    if (unauth_found && !retried && parent_) {
        // Attempt one silent refresh
        // We reuse the KVClientImpl::connect() which updates jwt_ref_
        // Using a manual cast/access since they are friends or we call a method
        // But connect() is public.
        // We need to re-copy the reqs because they were cleared below? 
        // No, we haven't cleared them yet.
        if (parent_->connect()) {
            retried = true;
            goto retry_label;
        }
    }

    for(int i=0; i < shards_; ++i){
        for(auto& r : shard_results[i]){
            final_results.push_back(std::move(r));
        }
    }
    
    shard_reqs_.clear();
    shard_reqs_.resize(shards_);
    return final_results;
}

// ── KVClient Public Wrappers ────────────────────────────────────────────────
KVClient::KVClient(const ClientOptions& options) : pimpl_(std::make_unique<KVClientImpl>(options)) {}
KVClient::~KVClient() = default;

bool KVClient::connect() {
    return pimpl_->connect();
}

std::string KVClient::register_account(const std::string& client_id) {
    return pimpl_->register_account(client_id);
}

Result KVClient::put(const std::string& key, const std::string& value) { return pimpl_->execute_single(kv::PUT, key, value); }
Result KVClient::get(const std::string& key) { return pimpl_->execute_single(kv::GET, key); }
Result KVClient::del(const std::string& key) { return pimpl_->execute_single(kv::DELETE, key); }

Pipeline KVClient::pipeline() { return pimpl_->pipeline(); }

} // namespace kv

// ── Standalone Benchmark Main (Optional) ────────────────────────────────────
// Compile with: g++ -DSDK_BUILD_MAIN ...
#ifdef SDK_BUILD_MAIN
#include <iostream>
#include <atomic>
#include <chrono>

int main(int argc, char** argv) {
    if (argc < 3) {
        std::cout << "Usage: ./kv_sdk_bench <THREADS> <SECONDS> [SERVER_IP]\n";
        return 0;
    }

    int num_threads = std::stoi(argv[1]);
    int duration_s = std::stoi(argv[2]);
    std::string server_ip = (argc >= 4) ? argv[3] : "127.0.0.1";

    kv::ClientOptions opts;
    opts.server_ip = server_ip;
    opts.api_key = "initial-pass";
    opts.ca_cert_path = "ca.crt";

    kv::KVClient client(opts);
    if (!client.connect()) {
        std::cerr << "Connect failed" << std::endl;
        return 1;
    }

    std::atomic<long> total_ops{0};
    auto start = std::chrono::steady_clock::now();

    std::vector<std::thread> workers;
    for (int t = 0; t < num_threads; ++t) {
        workers.emplace_back([&, t]() {
            unsigned int seed = t;
            while (true) {
                if (std::chrono::duration_cast<std::chrono::seconds>(std::chrono::steady_clock::now() - start).count() >= duration_s) break;
                
                auto res = client.put("k_" + std::to_string(rand_r(&seed) % 1000000), "v");
                if (res.success) total_ops++;
            }
        });
    }

    for (auto& w : workers) w.join();
    auto end = std::chrono::steady_clock::now();
    double elapsed = std::chrono::duration<double>(end - start).count();

    std::cout << "TPS: " << (long)(total_ops.load() / elapsed) << std::endl;
    return 0;
}
#endif
