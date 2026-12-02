#include "lemon/cluster/cluster_manager.h"

#include <algorithm>
#include <set>
#include <sstream>
#include <utility>
#include "lemon/cluster/cluster_settings.h"
#include "lemon/utils/aixlog.hpp"

namespace lemon {
namespace cluster {

namespace {

using Kind = DeploymentRejected::Kind;

std::vector<std::string> split_args(const std::string& args) {
    std::istringstream in(args);
    std::vector<std::string> tokens;
    for (std::string token; in >> token;) {
        tokens.push_back(token);
    }
    return tokens;
}

bool has_flag(const std::vector<std::string>& tokens, std::initializer_list<const char*> names) {
    for (const auto& token : tokens) {
        for (const char* name : names) {
            const std::string flag = name;
            if (token == flag || token.rfind(flag + "=", 0) == 0) return true;
        }
    }
    return false;
}

long long epoch_seconds(std::chrono::system_clock::time_point t) {
    return std::chrono::duration_cast<std::chrono::seconds>(t.time_since_epoch()).count();
}

class Cancelled : public std::runtime_error {
public:
    Cancelled() : std::runtime_error("the deployment was stopped") {}
};

} // namespace

const char* to_string(DeploymentState state) {
    switch (state) {
        case DeploymentState::Validating: return "validating";
        case DeploymentState::Preparing: return "preparing";
        case DeploymentState::Starting: return "starting";
        case DeploymentState::Serving: return "serving";
        case DeploymentState::Stopping: return "stopping";
        case DeploymentState::Stopped: return "stopped";
        case DeploymentState::Failed: return "failed";
    }
    return "failed";
}

json DeploymentStatus::to_json() const {
    json node_list = json::array();
    for (const auto& n : nodes) {
        node_list.push_back({{"name", n.name},
                             {"node_id", n.node_id},
                             {"address", n.address},
                             {"local", n.local},
                             {"state", n.state},
                             {"endpoint", n.endpoint},
                             {"error", n.error}});
    }
    return {{"name", name},
            {"model", model},
            {"engine", engine},
            {"alias", alias},
            {"backend", backend},
            {"state", cluster::to_string(state)},
            {"error", error},
            {"head_args", head_args},
            {"notes", notes},
            {"nodes", node_list},
            {"created_at", epoch_seconds(created)},
            {"updated_at", epoch_seconds(updated)}};
}

ClusterManager::ClusterManager(NodeRegistry& registry, ClusterHooks hooks, ClusterManagerOptions options)
    : registry_(registry),
      hooks_(std::move(hooks)),
      options_(options),
      stop_timeout_seconds_(options.stop_timeout.count()) {}

ClusterManager::~ClusterManager() {
    shutdown();
}

std::unique_ptr<ClusterManager::Deployment> ClusterManager::validate(const DeploymentSpec& spec) {
    auto invalid = [](const std::string& message) { return DeploymentRejected(Kind::Invalid, message); };

    if (spec.engine != kLlamacppRpcEngine) {
        throw invalid("unsupported engine '" + spec.engine + "'; the only engine is '" +
                      kLlamacppRpcEngine + "'");
    }
    if (!is_valid_node_name(spec.name)) {
        throw invalid(std::string("deployment name must be ") + kNodeNameRule);
    }
    if (spec.ctx_size <= 0) {
        throw invalid("ctx_size must be set to a positive context size");
    }
    std::string recipe;
    try {
        recipe = hooks_.model_recipe(spec.model);
    } catch (const std::exception& e) {
        throw invalid("unknown model '" + spec.model + "': " + e.what());
    }
    if (recipe != "llamacpp") {
        throw invalid("model '" + spec.model + "' uses the " + recipe +
                      " recipe; the llamacpp-rpc engine needs a llamacpp model");
    }

    const json& eo = spec.engine_options;
    if (!eo.is_object()) {
        throw invalid("engine_options must be an object");
    }
    for (const char* key : {"llamacpp_backend", "llamacpp_args"}) {
        if (eo.contains(key) && !eo[key].is_string()) {
            throw invalid(std::string("engine_options.") + key + " must be a string");
        }
    }
    if (eo.contains("rpc_cache") && !eo["rpc_cache"].is_boolean()) {
        throw invalid("engine_options.rpc_cache must be a boolean");
    }
    std::string backend;
    try {
        backend = hooks_.resolve_backend(spec.model, eo.value("llamacpp_backend", ""));
    } catch (const std::exception& e) {
        throw invalid(e.what());
    }
    if (backend == "system" || hooks_.is_container_backend(backend)) {
        if (eo.value("llamacpp_backend", "").empty()) {
            throw invalid("the default llama.cpp backend here is " + backend +
                          ", which cannot run a cluster deployment; choose one in "
                          "engine_options.llamacpp_backend, such as vulkan or rocm");
        }
        throw invalid("llamacpp:" + backend + " cannot run a cluster deployment");
    }
    std::string extra_args = eo.value("llamacpp_args", "");
    std::vector<std::string> tokens = split_args(extra_args);
    if (has_flag(tokens, {"--rpc"})) {
        throw invalid("engine_options.llamacpp_args must not set --rpc; the deployment sets it");
    }

    auto d = std::make_unique<Deployment>();
    d->spec = spec;
    d->status.name = spec.name;
    d->status.model = spec.model;
    d->status.engine = spec.engine;
    d->status.alias = kDeploymentAliasPrefix + spec.name;
    d->status.backend = backend;
    d->status.created = d->status.updated = std::chrono::system_clock::now();

    // The head crashes the remote ROCm RPC server in llama.cpp's flash
    // attention kernel (ggml-cuda/fattn.cu), while Vulkan and local ROCm work.
    if (backend.rfind("rocm", 0) == 0 && !has_flag(tokens, {"-fa", "--flash-attn"})) {
        extra_args = extra_args.empty() ? "-fa off" : extra_args + " -fa off";
        d->status.notes.push_back(
            "flash attention turned off: it crashes llama.cpp's ROCm RPC server");
    }
    d->extra_args = extra_args;
    d->backend_option = eo.value("llamacpp_backend", "");

    if (spec.nodes.empty()) {
        throw invalid("nodes must name at least one worker");
    }
    const std::vector<NodeInfo> known = registry_.list();
    std::set<std::string> seen;
    bool has_worker = false;
    for (const auto& name : spec.nodes) {
        if (!seen.insert(name).second) {
            throw invalid("node '" + name + "' is listed twice");
        }
        auto it = std::find_if(known.begin(), known.end(),
                               [&](const NodeInfo& n) { return n.name == name; });
        if (it == known.end()) {
            throw invalid("unknown node '" + name + "'");
        }
        if (it->state != NodeState::Online) {
            throw DeploymentRejected(Kind::Conflict, "node '" + name + "' is offline");
        }
        NodeDeployment node;
        node.name = it->name;
        node.node_id = it->id;
        node.address = it->address;
        node.local = it->local;
        node.state = it->local ? "head" : "pending";
        has_worker = has_worker || !it->local;
        d->status.nodes.push_back(node);
    }
    if (!has_worker) {
        throw invalid("nodes must name at least one worker besides the coordinator");
    }
    d->rpc_asked.assign(d->status.nodes.size(), false);
    return d;
}

DeploymentStatus ClusterManager::deploy(const DeploymentSpec& spec) {
    std::unique_ptr<Deployment> d = validate(spec);
    std::unique_ptr<Deployment> replaced;
    DeploymentStatus first;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (shut_down_) {
            throw DeploymentRejected(Kind::Conflict, "the coordinator is stopping");
        }
        if (active_locked()) {
            throw DeploymentRejected(Kind::Conflict,
                                     "another deployment is active; stop it first");
        }
        auto it = deployments_.find(spec.name);
        if (it != deployments_.end()) {
            replaced = std::move(it->second);
            deployments_.erase(it);
        }
        Deployment& ref = *d;
        first = ref.status;
        deployments_[spec.name] = std::move(d);
        ref.thread = std::thread(&ClusterManager::run, this, std::ref(ref));
    }
    // A replaced deployment had finished; its thread only needs joining.
    if (replaced && replaced->thread.joinable()) {
        replaced->thread.join();
    }
    LOG(INFO, "Cluster") << "Deploying '" << spec.name << "': " << spec.model << " on "
                         << spec.nodes.size() << " node(s)" << std::endl;
    return first;
}

bool ClusterManager::stop(const std::string& name) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = deployments_.find(name);
    if (it == deployments_.end()) {
        return false;
    }
    it->second->stop_requested = true;
    it->second->wake.notify_all();
    return true;
}

std::optional<DeploymentStatus> ClusterManager::status(const std::string& name) const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = deployments_.find(name);
    if (it == deployments_.end()) {
        return std::nullopt;
    }
    return it->second->status;
}

void ClusterManager::shutdown(std::chrono::seconds stop_timeout) {
    std::vector<Deployment*> all;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (shut_down_) return;
        shut_down_ = true;
        stop_timeout_seconds_ = std::min<long long>(stop_timeout_seconds_, stop_timeout.count());
        for (auto& [name, d] : deployments_) {
            d->stop_requested = true;
            d->wake.notify_all();
            all.push_back(d.get());
        }
    }
    for (Deployment* d : all) {
        if (d->thread.joinable()) {
            d->thread.join();
        }
    }
}

bool ClusterManager::active_locked() const {
    for (const auto& [name, d] : deployments_) {
        if (d->status.state != DeploymentState::Stopped && d->status.state != DeploymentState::Failed) {
            return true;
        }
    }
    return false;
}

void ClusterManager::set_state(Deployment& d, DeploymentState state) {
    std::lock_guard<std::mutex> lock(mutex_);
    d.status.state = state;
    d.status.updated = std::chrono::system_clock::now();
}

void ClusterManager::set_node(Deployment& d, size_t index, const std::string& state,
                              const std::string& error) {
    std::lock_guard<std::mutex> lock(mutex_);
    d.status.nodes[index].state = state;
    d.status.nodes[index].error = error;
    d.status.updated = std::chrono::system_clock::now();
}

void ClusterManager::run(Deployment& d) {
    try {
        prepare(d);
        start_head(d);
        const std::string problem = serve(d);
        if (problem.empty()) {
            stop_everything(d);
            set_state(d, DeploymentState::Stopped);
            return;
        }
        LOG(ERROR, "Cluster") << "Deployment '" << d.spec.name << "' failed: " << problem << std::endl;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            d.status.error = problem;
        }
        stop_everything(d, true);
        set_state(d, DeploymentState::Failed);
    } catch (const std::exception& e) {
        const bool cancelled = d.stop_requested;
        if (!cancelled) {
            LOG(ERROR, "Cluster") << "Deployment '" << d.spec.name << "' failed: " << e.what() << std::endl;
            std::lock_guard<std::mutex> lock(mutex_);
            d.status.error = e.what();
        }
        stop_everything(d);
        set_state(d, cancelled ? DeploymentState::Stopped : DeploymentState::Failed);
    }
}

std::string ClusterManager::serve(Deployment& d) {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        d.status.state = DeploymentState::Serving;
        d.status.updated = std::chrono::system_clock::now();
    }
    LOG(INFO, "Cluster") << "Deployment '" << d.spec.name << "' is serving as " << d.status.alias
                         << std::endl;
    while (true) {
        {
            std::unique_lock<std::mutex> lock(mutex_);
            if (d.wake.wait_for(lock, options_.wait_slice, [&d] { return d.stop_requested.load(); })) {
                return "";
            }
        }
        std::string problem = health_problem(d);
        if (!problem.empty()) {
            return problem;
        }
    }
}

// No automatic restart: a lost worker fails the deployment, and a new deploy
// request starts it again.
std::string ClusterManager::health_problem(const Deployment& d) {
    registry_.expire();
    const std::vector<NodeInfo> nodes = registry_.list();
    for (const auto& planned : d.status.nodes) {
        if (planned.local) continue;
        auto it = std::find_if(nodes.begin(), nodes.end(),
                               [&](const NodeInfo& n) { return n.id == planned.node_id; });
        if (it == nodes.end() || it->state != NodeState::Online) {
            return "node '" + planned.name + "' went offline";
        }
        // A missing entry is normal until the worker's first poll after rpc_start.
        const json& processes = it->status.contains("processes") ? it->status["processes"] : json::array();
        for (const auto& p : processes) {
            if (p.is_object() && p.value("type", "") == "rpc_start" && !p.value("running", true)) {
                return "the RPC server on node '" + planned.name + "' exited";
            }
        }
    }
    if (!hooks_.is_loaded(d.spec.model)) {
        return "the model is no longer loaded on the coordinator";
    }
    return "";
}

void ClusterManager::prepare(Deployment& d) {
    set_state(d, DeploymentState::Preparing);
    const std::string& backend = d.status.backend;
    const std::string version = hooks_.prepare_local_backend(backend, d.stop_requested);
    if (d.stop_requested) throw Cancelled();

    const bool use_cache = d.spec.engine_options.value("rpc_cache", true);
    std::vector<std::string> ops(d.status.nodes.size());
    for (size_t i = 0; i < d.status.nodes.size(); ++i) {
        const NodeDeployment& node = d.status.nodes[i];
        if (node.local) continue;
        const json args = {{"backend", backend},
                           {"version", version},
                           {"bind_host", node.address},
                           {"use_cache", use_cache}};
        try {
            ops[i] = registry_.enqueue(node.node_id, "rpc_start", args);
        } catch (const std::exception& e) {
            set_node(d, i, "failed", e.what());
            throw std::runtime_error("node '" + node.name + "': " + e.what());
        }
        d.rpc_asked[i] = true;
        set_node(d, i, "preparing");
    }

    for (size_t i = 0; i < d.status.nodes.size(); ++i) {
        if (ops[i].empty()) continue;
        const std::string name = d.status.nodes[i].name;
        auto result = wait_for(d, ops[i], options_.prepare_timeout, true);
        if (d.stop_requested) throw Cancelled();
        if (!result) {
            const std::string error = "no answer to rpc_start: the node went offline or timed out";
            set_node(d, i, "failed", error);
            throw std::runtime_error("node '" + name + "': " + error);
        }
        if (!result->ok) {
            set_node(d, i, "failed", result->error);
            throw std::runtime_error("node '" + name + "': " + result->error);
        }
        const std::string endpoint = result->data.value("endpoint", "");
        if (endpoint.empty()) {
            set_node(d, i, "failed", "rpc_start returned no endpoint");
            throw std::runtime_error("node '" + name + "': rpc_start returned no endpoint");
        }
        {
            std::lock_guard<std::mutex> lock(mutex_);
            d.status.nodes[i].endpoint = endpoint;
        }
        set_node(d, i, "ready");
    }
}

void ClusterManager::start_head(Deployment& d) {
    set_state(d, DeploymentState::Starting);
    std::string endpoints;
    for (const auto& node : d.status.nodes) {
        if (node.local) continue;
        endpoints += (endpoints.empty() ? "" : ",") + node.endpoint;
    }
    const std::string head_args = (d.extra_args.empty() ? "" : d.extra_args + " ") + "--rpc " + endpoints;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        d.status.head_args = head_args;
    }
    json options = {{"ctx_size", d.spec.ctx_size}, {"llamacpp_args", head_args}};
    if (!d.backend_option.empty()) {
        options["llamacpp_backend"] = d.backend_option;
    }
    // Unload on cleanup even if loading fails part way.
    d.head_loaded = true;
    hooks_.load(d.spec.model, options, &d.stop_requested);
    if (d.stop_requested) throw Cancelled();
    hooks_.set_alias(d.status.alias, d.spec.model);
    d.alias_set = true;
}

void ClusterManager::stop_everything(Deployment& d, bool reset_head) {
    set_state(d, DeploymentState::Stopping);
    if (d.alias_set) {
        try {
            hooks_.remove_alias(d.status.alias);
        } catch (const std::exception& e) {
            LOG(WARNING, "Cluster") << "Could not remove " << d.status.alias << ": " << e.what() << std::endl;
        }
        d.alias_set = false;
    }
    // After a lost worker the head can hold requests that never return; a plain
    // unload would wait for them.
    if (d.head_loaded && reset_head) {
        try {
            hooks_.reset_head(d.spec.model, d.status.error);
        } catch (const std::exception& e) {
            LOG(WARNING, "Cluster") << "Could not reset " << d.spec.model << ": " << e.what() << std::endl;
        }
    }
    if (d.head_loaded) {
        try {
            hooks_.unload(d.spec.model);
        } catch (const std::exception& e) {
            LOG(WARNING, "Cluster") << "Could not unload " << d.spec.model << ": " << e.what() << std::endl;
        }
        d.head_loaded = false;
    }

    // A worker that cannot confirm stops its RPC server on its own once it
    // loses contact with the coordinator.
    const std::string pending_note = "not confirmed; the worker stops its RPC server when it loses contact";
    std::vector<std::string> ops(d.status.nodes.size());
    for (size_t i = 0; i < d.status.nodes.size(); ++i) {
        if (d.status.nodes[i].local) {
            set_node(d, i, "stopped");
            continue;
        }
        if (!d.rpc_asked[i]) {
            set_node(d, i, "stopped", d.status.nodes[i].error);
            continue;
        }
        try {
            ops[i] = registry_.enqueue(d.status.nodes[i].node_id, "rpc_stop", json::object());
            set_node(d, i, "stopping", d.status.nodes[i].error);
        } catch (const std::exception&) {
            set_node(d, i, "cleanup_pending", pending_note);
        }
    }
    for (size_t i = 0; i < d.status.nodes.size(); ++i) {
        if (ops[i].empty()) continue;
        auto result = wait_for(d, ops[i], std::chrono::seconds(stop_timeout_seconds_.load()), false);
        if (result && result->ok) {
            set_node(d, i, "stopped", d.status.nodes[i].error);
        } else {
            set_node(d, i, "cleanup_pending", pending_note);
        }
        d.rpc_asked[i] = false;
    }
}

std::optional<OperationResult> ClusterManager::wait_for(Deployment& d, const std::string& op_id,
                                                        std::chrono::seconds timeout, bool cancellable) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (true) {
        // Marks a silent node offline, which drops its operations and ends this wait.
        registry_.expire();
        if (cancellable && d.stop_requested) return std::nullopt;
        if (!registry_.operation_pending(op_id)) return std::nullopt;
        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline) {
            registry_.wait_result(op_id, std::chrono::milliseconds(0));
            return std::nullopt;
        }
        const auto slice = std::min<std::chrono::milliseconds>(
            options_.wait_slice, std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now));
        if (auto result = registry_.wait_result(op_id, slice, false)) {
            return result;
        }
    }
}

} // namespace cluster
} // namespace lemon
