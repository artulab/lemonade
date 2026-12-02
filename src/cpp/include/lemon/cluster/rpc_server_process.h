#pragma once

#include <memory>
#include <mutex>
#include <string>
#include <vector>
#include <lemon/server_process.h>

namespace lemon {
namespace cluster {

struct RpcServerOptions {
    std::string backend;     // Resolved llama.cpp backend, e.g. "rocm-stable", "vulkan", "system"
    std::string bind_host;   // One specific address; wildcard addresses are refused
    int port = 50052;
    std::string device;      // Optional comma-separated ggml device list (-d)
    bool use_cache = false;  // -c: cache large tensors under LLAMA_CACHE
    int ready_timeout_seconds = 60;
    std::string pid_file;    // Optional; records the server so a later lemond can stop a leftover one
    // Run under `lemond --supervise-child`, which stops the server when lemond
    // exits, where the OS does not (macOS). Linux children already get SIGTERM
    // on lemond's exit, and Windows children share its job object.
#ifdef __APPLE__
    bool use_supervisor = true;
#else
    bool use_supervisor = false;
#endif
};

// The command line that runs PROGRAM ARGS under lemond's supervisor mode.
std::vector<std::string> supervised_command(const std::string& lemond, const std::string& pid_file,
                                            const std::string& program,
                                            const std::vector<std::string>& args);

class RpcServer {
public:
    virtual ~RpcServer() = default;
    virtual void start(const RpcServerOptions& options) = 0;
    virtual void stop() = 0;
    virtual bool running() const = 0;
    virtual std::string endpoint() const = 0;
    virtual int pid() const = 0;
};

// Returns an empty string when the options can be used to start a server.
std::string validate_rpc_server_options(const RpcServerOptions& options);

std::vector<std::string> build_rpc_server_args(const RpcServerOptions& options);

// Looks in `dir` for ggml-rpc-server, then the pre-rename rpc-server.
// Returns an empty string when neither exists.
std::string find_rpc_server_binary(const std::string& dir);

// Owns one ggml-rpc-server process from the installed llama.cpp backend,
// started with the same runtime environment llama-server gets.
class RpcServerProcess : public RpcServer {
public:
    RpcServerProcess() = default;
    ~RpcServerProcess() override;

    RpcServerProcess(const RpcServerProcess&) = delete;
    RpcServerProcess& operator=(const RpcServerProcess&) = delete;

    // Starts the server and waits until its port accepts connections.
    // Throws std::invalid_argument for bad options and std::runtime_error
    // when the binary is missing, a server is already running, or it does
    // not become ready.
    void start(const RpcServerOptions& options) override;

    // Safe to call repeatedly and when nothing is running.
    void stop() override;

    bool running() const override;

    // "host:port" for llama-server --rpc; empty when not started.
    std::string endpoint() const override;

    // 0 when not started. With the supervisor, the supervisor's pid.
    int pid() const override;

private:
    void stop_locked();

    mutable std::mutex mutex_;
    std::unique_ptr<NativeProcess> process_;
    std::string endpoint_;
    std::string pid_file_;
};

} // namespace cluster
} // namespace lemon
