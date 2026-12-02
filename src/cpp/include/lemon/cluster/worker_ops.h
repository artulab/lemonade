#pragma once

#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <nlohmann/json.hpp>
#include "lemon/cluster/rpc_server_process.h"

namespace lemon {

using json = nlohmann::json;

namespace cluster {

struct WorkerOpsDeps {
    // Installs llama.cpp `backend`; aborts when `cancelled` returns true.
    std::function<void(const std::string& backend, const std::function<bool()>& cancelled)> install_backend;
    // The installed version of llama.cpp `backend`, e.g. "b12109".
    std::function<std::string(const std::string& backend)> installed_version;
    std::function<std::unique_ptr<RpcServer>()> make_rpc_server;
    // The first free port at or above `start`.
    std::function<int(int start)> free_port;
    std::string pid_file;  // Where the running server is recorded; empty for none
};

// The operations a coordinator may ask a worker to run. There is deliberately
// no operation that runs an arbitrary command.
class WorkerOps {
public:
    // Stops a server that a previous lemond left running.
    explicit WorkerOps(WorkerOpsDeps deps);
    ~WorkerOps();

    WorkerOps(const WorkerOps&) = delete;
    WorkerOps& operator=(const WorkerOps&) = delete;

    // args: {backend, version, bind_host, device?, use_cache?}. Installs the
    // backend, refuses a version other than the coordinator's, and starts the
    // RPC server. Returns {endpoint, pid}. With the same arguments while running
    // it returns the running server; with others it throws.
    json rpc_start(const json& args);

    // Returns {"stopped": bool}. Safe to repeat.
    json rpc_stop(const json& args);

    // {"processes": [{type, pid, endpoint, running, backend}]}
    json status() const;

    // Stops the server and cancels a start that is still installing.
    void stop_all(const std::string& reason);

    // stop_all(), and refuse later starts.
    void shutdown();

private:
    struct Running {
        std::unique_ptr<RpcServer> server;
        RpcServerOptions options;
    };

    WorkerOpsDeps deps_;
    mutable std::mutex mutex_;
    Running running_;
    // Bumped by stop_all(); a start that sees it change gives up.
    std::atomic<unsigned long long> generation_{0};
    std::atomic<bool> shut_down_{false};
};

} // namespace cluster
} // namespace lemon
