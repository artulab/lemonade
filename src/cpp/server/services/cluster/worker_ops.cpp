#include "lemon/cluster/worker_ops.h"

#include <stdexcept>
#include <utility>
#include "lemon/cluster/pid_file.h"
#include "lemon/utils/aixlog.hpp"

namespace lemon {
namespace cluster {

namespace {

constexpr int kFirstRpcPort = 50052;
constexpr int kPortAttempts = 3;

std::string required_string(const json& args, const char* name) {
    if (!args.contains(name) || !args[name].is_string() || args[name].get<std::string>().empty()) {
        throw std::invalid_argument(std::string("rpc_start needs a non-empty string '") + name + "'");
    }
    return args[name].get<std::string>();
}

bool same_request(const RpcServerOptions& a, const RpcServerOptions& b) {
    return a.backend == b.backend && a.bind_host == b.bind_host && a.device == b.device &&
           a.use_cache == b.use_cache;
}

} // namespace

WorkerOps::WorkerOps(WorkerOpsDeps deps) : deps_(std::move(deps)) {
    if (stop_stale_process(deps_.pid_file)) {
        LOG(WARNING, "Cluster") << "Stopped an RPC server left running by a previous lemond" << std::endl;
    }
}

WorkerOps::~WorkerOps() {
    shutdown();
}

json WorkerOps::rpc_start(const json& args) {
    if (shut_down_) {
        throw std::runtime_error("the worker is stopping");
    }
    RpcServerOptions options;
    options.backend = required_string(args, "backend");
    const std::string version = required_string(args, "version");
    options.bind_host = required_string(args, "bind_host");
    options.device = args.value("device", "");
    options.use_cache = args.value("use_cache", false);
    options.pid_file = deps_.pid_file;
    if (options.backend == "system") {
        throw std::invalid_argument(
            "the system llama.cpp backend cannot join a cluster: its version cannot be checked");
    }

    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (running_.server && running_.server->running()) {
            if (same_request(running_.options, options)) {
                return {{"endpoint", running_.server->endpoint()}, {"pid", running_.server->pid()}};
            }
            throw std::runtime_error("an RPC server is already running for llamacpp:" +
                                     running_.options.backend + " at " +
                                     running_.server->endpoint() + "; stop it first");
        }
        running_ = Running{};
    }

    const unsigned long long generation = generation_;
    auto cancelled = [this, generation] { return shut_down_ || generation_ != generation; };
    deps_.install_backend(options.backend, cancelled);
    if (cancelled()) {
        throw std::runtime_error("rpc_start was cancelled");
    }

    const std::string installed = deps_.installed_version(options.backend);
    if (installed != version) {
        throw std::runtime_error("this worker has llamacpp:" + options.backend + " " +
                                 (installed.empty() ? "with no version" : installed) +
                                 " but the coordinator runs " + version +
                                 "; pin the same version on both");
    }

    int port = kFirstRpcPort;
    for (int attempt = 1;; ++attempt) {
        options.port = deps_.free_port(port);
        std::unique_ptr<RpcServer> server = deps_.make_rpc_server();
        try {
            server->start(options);
        } catch (const std::invalid_argument&) {
            throw;
        } catch (const std::exception& e) {
            // Another program can take the port between the search and the bind.
            if (attempt >= kPortAttempts || cancelled()) throw;
            LOG(WARNING, "Cluster") << "RPC server did not start on port " << options.port << " ("
                                    << e.what() << "); trying the next port" << std::endl;
            port = options.port + 1;
            continue;
        }
        std::lock_guard<std::mutex> lock(mutex_);
        if (cancelled()) {
            server->stop();
            throw std::runtime_error("rpc_start was cancelled");
        }
        json result = {{"endpoint", server->endpoint()}, {"pid", server->pid()}};
        running_ = Running{std::move(server), options};
        return result;
    }
}

json WorkerOps::rpc_stop(const json&) {
    std::lock_guard<std::mutex> lock(mutex_);
    const bool had = static_cast<bool>(running_.server);
    if (had) {
        running_.server->stop();
    }
    running_ = Running{};
    return {{"stopped", had}};
}

json WorkerOps::status() const {
    std::lock_guard<std::mutex> lock(mutex_);
    json processes = json::array();
    if (running_.server) {
        processes.push_back({{"type", "rpc_start"},
                             {"pid", running_.server->pid()},
                             {"endpoint", running_.server->endpoint()},
                             {"running", running_.server->running()},
                             {"backend", running_.options.backend}});
    }
    return {{"processes", processes}};
}

void WorkerOps::stop_all(const std::string& reason) {
    ++generation_;
    std::lock_guard<std::mutex> lock(mutex_);
    if (running_.server) {
        LOG(WARNING, "Cluster") << "Stopping the RPC server: " << reason << std::endl;
        running_.server->stop();
    }
    running_ = Running{};
}

void WorkerOps::shutdown() {
    shut_down_ = true;
    stop_all("the worker is stopping");
}

} // namespace cluster
} // namespace lemon
