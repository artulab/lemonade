#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
#include <nlohmann/json.hpp>
#include "lemon/cluster/node_registry.h"

namespace lemon {

using json = nlohmann::json;

namespace cluster {

constexpr const char* kLlamacppRpcEngine = "llamacpp-rpc";
constexpr const char* kDeploymentAliasPrefix = "cluster.";

struct DeploymentSpec {
    std::string name;
    std::string model;
    std::vector<std::string> nodes;  // Node names; the coordinator may be one of them
    int ctx_size = 0;
    std::string engine;
    json engine_options = json::object();  // llamacpp-rpc: {llamacpp_backend, llamacpp_args}
};

enum class DeploymentState { Validating, Preparing, Starting, Serving, Stopping, Stopped, Failed };

const char* to_string(DeploymentState state);

struct NodeDeployment {
    std::string name;
    std::string node_id;
    std::string address;
    bool local = false;
    std::string state;     // head | pending | preparing | ready | failed | stopping | stopped | cleanup_pending
    std::string endpoint;  // The worker's RPC server, once ready
    std::string error;
};

struct DeploymentStatus {
    std::string name;
    std::string model;
    std::string engine;
    std::string alias;
    std::string backend;
    DeploymentState state = DeploymentState::Validating;
    std::string error;
    std::string head_args;           // llamacpp_args the head was loaded with
    std::vector<std::string> notes;  // Adjustments the manager made, such as turning flash attention off
    std::vector<NodeDeployment> nodes;
    std::chrono::system_clock::time_point created;
    std::chrono::system_clock::time_point updated;

    json to_json() const;
};

// Why deploy() refused a request, so a route can answer 400 or 409.
class DeploymentRejected : public std::runtime_error {
public:
    enum class Kind { Invalid, Conflict };
    DeploymentRejected(Kind kind, const std::string& message) : std::runtime_error(message), kind(kind) {}
    Kind kind;
};

// Everything the manager does outside the cluster goes through these, so the
// lifecycle is testable without a Router. They run on the manager's thread,
// never on an HTTP handler thread.
struct ClusterHooks {
    std::function<std::string(const std::string& model)> model_recipe;  // Throws for an unknown model
    // The backend a load of `model` would use with `option` ("" for the default),
    // with aliases resolved, e.g. "rocm" -> "rocm-stable".
    std::function<std::string(const std::string& model, const std::string& option)> resolve_backend;
    std::function<bool(const std::string& backend)> is_container_backend;
    // Installs the backend on the coordinator and returns its installed
    // version, which every worker must match.
    std::function<std::string(const std::string& backend, const std::atomic<bool>& cancel)> prepare_local_backend;
    // options: {ctx_size, llamacpp_backend, llamacpp_args}
    std::function<void(const std::string& model, const json& options, std::atomic<bool>* cancel)> load;
    std::function<void(const std::string& model)> unload;
    // Whether the model's head process is loaded and alive.
    std::function<bool(const std::string& model)> is_loaded;
    // Stops the head's process at once, so requests stuck on a lost worker fail
    // now instead of holding up the unload that follows.
    std::function<void(const std::string& model, const std::string& reason)> reset_head;
    std::function<void(const std::string& alias, const std::string& target)> set_alias;  // Throws on failure
    std::function<void(const std::string& alias)> remove_alias;
};

struct ClusterManagerOptions {
    // A worker may be downloading a large backend before it can answer.
    std::chrono::seconds prepare_timeout{1800};
    std::chrono::seconds stop_timeout{60};
    // How often waits check for a stop request and expire silent nodes.
    std::chrono::milliseconds wait_slice{1000};
};

// The deployment lifecycle for the llamacpp-rpc engine: start an RPC server on
// each worker, load the model on the coordinator with --rpc pointing at them,
// and serve it under the alias cluster.<name>. One deployment is active at a
// time; finished ones stay readable until a new one takes their name.
class ClusterManager {
public:
    ClusterManager(NodeRegistry& registry, ClusterHooks hooks, ClusterManagerOptions options = {});
    ~ClusterManager();

    ClusterManager(const ClusterManager&) = delete;
    ClusterManager& operator=(const ClusterManager&) = delete;

    // Checks the request, then starts the deployment on its own thread and
    // returns its first status. Throws DeploymentRejected.
    DeploymentStatus deploy(const DeploymentSpec& spec);

    // Requests a stop and returns at once. False for an unknown name; true,
    // and nothing more, for a deployment that already stopped.
    bool stop(const std::string& name);

    std::optional<DeploymentStatus> status(const std::string& name) const;

    // Stops the active deployment and waits for it to finish, waiting at most
    // `stop_timeout` for each worker to confirm.
    void shutdown(std::chrono::seconds stop_timeout = std::chrono::seconds(10));

private:
    struct Deployment {
        DeploymentSpec spec;
        DeploymentStatus status;
        std::string extra_args;
        // As requested: the head's load resolves it itself, while workers get
        // the resolved name (status.backend).
        std::string backend_option;
        std::atomic<bool> stop_requested{false};
        std::condition_variable wake;
        std::thread thread;
        std::vector<bool> rpc_asked;  // Workers sent rpc_start, which need rpc_stop
        bool alias_set = false;
        bool head_loaded = false;
    };

    std::unique_ptr<Deployment> validate(const DeploymentSpec& spec);
    void run(Deployment& d);
    void prepare(Deployment& d);
    void start_head(Deployment& d);
    // Returns why a serving deployment must fail, or "" when it was asked to stop.
    std::string serve(Deployment& d);
    std::string health_problem(const Deployment& d);
    void stop_everything(Deployment& d, bool reset_head = false);
    std::optional<OperationResult> wait_for(Deployment& d, const std::string& op_id,
                                            std::chrono::seconds timeout, bool cancellable);
    void set_state(Deployment& d, DeploymentState state);
    void set_node(Deployment& d, size_t index, const std::string& state, const std::string& error = "");
    bool active_locked() const;

    NodeRegistry& registry_;
    ClusterHooks hooks_;
    ClusterManagerOptions options_;
    std::atomic<long long> stop_timeout_seconds_;
    mutable std::mutex mutex_;
    std::map<std::string, std::unique_ptr<Deployment>> deployments_;
    bool shut_down_ = false;
};

} // namespace cluster
} // namespace lemon
