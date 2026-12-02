#include <atomic>
#include <chrono>
#include <cstdio>
#include <functional>
#include <map>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
#include <lemon/cluster/cluster_manager.h>
#include <lemon/cluster/node_registry.h>

using namespace std::chrono_literals;
using lemon::json;
using lemon::cluster::ClusterHooks;
using lemon::cluster::ClusterManager;
using lemon::cluster::ClusterManagerOptions;
using lemon::cluster::DeploymentRejected;
using lemon::cluster::DeploymentSpec;
using lemon::cluster::DeploymentState;
using lemon::cluster::DeploymentStatus;
using lemon::cluster::NodeRegistry;
using lemon::cluster::NodeRegistryOptions;
using lemon::cluster::Operation;
using lemon::cluster::OperationResult;
using Clock = std::chrono::steady_clock;

static int passed = 0;
static int failures = 0;

static void check(bool cond, const char* desc) {
    if (cond) {
        std::printf("[PASS] %s\n", desc);
        ++passed;
    } else {
        std::printf("[FAIL] %s\n", desc);
        ++failures;
    }
}

// A clock the test can move forward to push a silent node past its lease.
struct FakeClock {
    std::mutex mutex;
    Clock::time_point now = Clock::now();
    Clock::time_point get() {
        std::lock_guard<std::mutex> lock(mutex);
        return now;
    }
    void advance(std::chrono::seconds s) {
        std::lock_guard<std::mutex> lock(mutex);
        now += s;
    }
};

// Plays a worker: heartbeats, takes operations and answers them.
class FakeWorker {
public:
    std::function<OperationResult(const Operation&)> respond;
    std::atomic<bool> silent{false};  // stops heartbeating and answering
    std::atomic<bool> rpc_running{true};  // what the worker reports for its RPC server

    FakeWorker(NodeRegistry& registry, const std::string& token, const std::string& name,
               const std::string& address)
        : registry_(registry), address_(address) {
        auto r = registry_.enroll(token, name, "1.2.3", address);
        id_ = r.node_id;
        respond = [this](const Operation& op) {
            if (op.type == "rpc_start") return OperationResult{op.id, true, {{"endpoint", address_ + ":50052"}}, ""};
            return OperationResult{op.id, true, {{"stopped", true}}, ""};
        };
        thread_ = std::thread([this] { loop(); });
    }
    ~FakeWorker() {
        done_ = true;
        thread_.join();
    }

    std::vector<Operation> received() {
        std::lock_guard<std::mutex> lock(mutex_);
        return received_;
    }
    size_t count(const std::string& type) {
        size_t n = 0;
        for (const auto& op : received()) n += op.type == type;
        return n;
    }

private:
    void loop() {
        std::vector<OperationResult> results;
        while (!done_) {
            if (silent) {
                std::this_thread::sleep_for(10ms);
                continue;
            }
            json processes = json::array();
            if (serving_) {
                processes.push_back({{"type", "rpc_start"}, {"running", rpc_running.load()}});
            }
            registry_.heartbeat(id_, {{"processes", processes}}, results);
            results.clear();
            for (const auto& op : registry_.take_operations(id_, 20ms)) {
                {
                    std::lock_guard<std::mutex> lock(mutex_);
                    received_.push_back(op);
                }
                OperationResult r = respond(op);
                if (r.ok) serving_ = op.type == "rpc_start";
                results.push_back(r);
            }
        }
    }

    NodeRegistry& registry_;
    std::string address_;
    std::string id_;
    std::atomic<bool> done_{false};
    bool serving_ = false;
    std::mutex mutex_;
    std::vector<Operation> received_;
    std::thread thread_;
};

struct FakeHooks {
    std::mutex mutex;
    std::vector<json> loads;
    std::vector<std::string> unloads;
    std::map<std::string, std::string> aliases;
    std::vector<std::string> removed_aliases;
    std::atomic<bool> fail_load{false};
    std::atomic<bool> block_load{false};
    std::atomic<bool> loaded{false};
    std::vector<std::string> events;  // remove_alias, reset, unload in call order
    int loads_seen() {
        std::lock_guard<std::mutex> lock(mutex);
        return static_cast<int>(loads.size());
    }

    ClusterHooks hooks() {
        ClusterHooks h;
        h.model_recipe = [](const std::string& model) -> std::string {
            if (model == "Unknown") throw std::runtime_error("not in the registry");
            return model == "Image-Model" ? "sd-cpp" : "llamacpp";
        };
        h.resolve_backend = [](const std::string& model, const std::string& option) {
            if (option.empty()) return std::string(model == "System-Default-Model" ? "system" : "vulkan");
            return option == "rocm" ? std::string("rocm-stable") : option;
        };
        h.is_container_backend = [](const std::string& backend) { return backend == "halobox"; };
        h.prepare_local_backend = [](const std::string&, const std::atomic<bool>&) { return std::string("b100"); };
        h.load = [this](const std::string& model, const json& options, std::atomic<bool>* cancel) {
            {
                std::lock_guard<std::mutex> lock(mutex);
                loads.push_back({{"model", model}, {"options", options}});
            }
            while (block_load && !(cancel && *cancel)) std::this_thread::sleep_for(5ms);
            if (fail_load) throw std::runtime_error("llama-server exited");
            loaded = true;
        };
        h.unload = [this](const std::string& model) {
            std::lock_guard<std::mutex> lock(mutex);
            unloads.push_back(model);
            events.push_back("unload");
            loaded = false;
        };
        h.is_loaded = [this](const std::string&) { return loaded.load(); };
        h.reset_head = [this](const std::string&, const std::string&) {
            std::lock_guard<std::mutex> lock(mutex);
            events.push_back("reset");
        };
        h.set_alias = [this](const std::string& alias, const std::string& target) {
            std::lock_guard<std::mutex> lock(mutex);
            aliases[alias] = target;
        };
        h.remove_alias = [this](const std::string& alias) {
            std::lock_guard<std::mutex> lock(mutex);
            aliases.erase(alias);
            removed_aliases.push_back(alias);
            events.push_back("remove_alias");
        };
        return h;
    }
};

struct Fixture {
    FakeClock clock;
    NodeRegistry registry;
    std::string token;
    FakeHooks fakes;
    std::unique_ptr<FakeWorker> b;
    std::unique_ptr<FakeWorker> c;
    std::unique_ptr<ClusterManager> manager;

    Fixture()
        : registry([this] {
              NodeRegistryOptions o;
              o.local_name = "node-a";
              o.local_address = "10.0.0.1";
              o.lemonade_version = "1.2.3";
              o.lease = std::chrono::seconds(60);
              o.clock = [this] { return clock.get(); };
              return o;
          }()) {
        token = registry.create_join_token();
        b = std::make_unique<FakeWorker>(registry, token, "node-b", "10.0.0.2");
        c = std::make_unique<FakeWorker>(registry, token, "node-c", "10.0.0.3");
        ClusterManagerOptions mo;
        mo.prepare_timeout = std::chrono::seconds(5);
        mo.stop_timeout = std::chrono::seconds(1);
        mo.wait_slice = 20ms;
        manager = std::make_unique<ClusterManager>(registry, fakes.hooks(), mo);
    }
    ~Fixture() {
        manager->shutdown();
        manager.reset();
        b.reset();
        c.reset();
    }

    // Moves the clock past the lease one second at a time, so live workers keep
    // heartbeating and only silent ones expire.
    void age_past_lease() {
        for (int i = 0; i < 61; ++i) {
            clock.advance(std::chrono::seconds(1));
            std::this_thread::sleep_for(40ms);
        }
    }

    bool wait_state(const std::string& name, DeploymentState state, std::chrono::milliseconds timeout = 5000ms) {
        const auto deadline = Clock::now() + timeout;
        while (Clock::now() < deadline) {
            auto s = manager->status(name);
            if (s && s->state == state) return true;
            std::this_thread::sleep_for(5ms);
        }
        return false;
    }
};

static DeploymentSpec spec(const std::string& backend = "vulkan") {
    DeploymentSpec s;
    s.name = "demo";
    s.model = "Big-Model";
    s.nodes = {"node-a", "node-b", "node-c"};
    s.ctx_size = 4096;
    s.engine = "llamacpp-rpc";
    s.engine_options = {{"llamacpp_backend", backend}};
    return s;
}

template <typename F>
static std::string rejection(F f, DeploymentRejected::Kind* kind = nullptr) {
    try {
        f();
    } catch (const DeploymentRejected& e) {
        if (kind) *kind = e.kind;
        return e.what();
    }
    return "";
}

static void test_happy_path_and_stop() {
    Fixture f;
    DeploymentStatus first = f.manager->deploy(spec());
    check(first.alias == "cluster.demo" && first.nodes.size() == 3, "deploy returns the first status");
    check(f.wait_state("demo", DeploymentState::Serving), "the deployment reaches serving");

    auto starts = f.b->received();
    check(starts.size() == 1 && starts[0].type == "rpc_start" && starts[0].args["backend"] == "vulkan" &&
              starts[0].args["version"] == "b100" && starts[0].args["bind_host"] == "10.0.0.2" &&
              starts[0].args["use_cache"] == true,
          "rpc_start carries the backend, the coordinator's version and the worker's address");
    {
        std::lock_guard<std::mutex> lock(f.fakes.mutex);
        check(f.fakes.loads.size() == 1 &&
                  f.fakes.loads[0]["options"]["llamacpp_args"] == "--rpc 10.0.0.2:50052,10.0.0.3:50052" &&
                  f.fakes.loads[0]["options"]["ctx_size"] == 4096 &&
                  f.fakes.loads[0]["options"]["llamacpp_backend"] == "vulkan",
              "the head loads with --rpc listing every worker");
        check(f.fakes.aliases["cluster.demo"] == "Big-Model", "the alias points at the model");
    }
    auto s = *f.manager->status("demo");
    check(s.nodes[0].state == "head" && s.nodes[1].state == "ready" &&
              s.nodes[1].endpoint == "10.0.0.2:50052" && s.notes.empty(),
          "status shows the head and the ready workers");
    check(s.to_json()["state"] == "serving" && s.to_json()["nodes"].size() == 3, "status serializes");

    check(f.manager->stop("demo"), "stop accepts the deployment");
    check(f.wait_state("demo", DeploymentState::Stopped), "the deployment stops");
    check(f.b->count("rpc_stop") == 1 && f.c->count("rpc_stop") == 1, "every worker gets rpc_stop");
    {
        std::lock_guard<std::mutex> lock(f.fakes.mutex);
        check(f.fakes.aliases.empty() && f.fakes.unloads.size() == 1, "the alias is removed and the head unloaded");
    }
    s = *f.manager->status("demo");
    check(s.nodes[1].state == "stopped" && s.nodes[2].state == "stopped" && s.nodes[0].state == "stopped",
          "every node ends stopped");
    check(f.manager->stop("demo") && !f.manager->stop("nope"), "stop is safe to repeat; unknown names are false");

    f.manager->deploy(spec());
    check(f.wait_state("demo", DeploymentState::Serving), "a stopped deployment's name can be deployed again");
}

static void test_refusals() {
    Fixture f;
    using Kind = DeploymentRejected::Kind;
    struct Case {
        const char* desc;
        std::function<void(DeploymentSpec&)> change;
        Kind kind;
    };
    std::vector<Case> cases = {
        {"unknown engine", [](DeploymentSpec& s) { s.engine = "vllm"; }, Kind::Invalid},
        {"invalid name", [](DeploymentSpec& s) { s.name = "a,b"; }, Kind::Invalid},
        {"missing ctx_size", [](DeploymentSpec& s) { s.ctx_size = 0; }, Kind::Invalid},
        {"unknown model", [](DeploymentSpec& s) { s.model = "Unknown"; }, Kind::Invalid},
        {"non-llamacpp model", [](DeploymentSpec& s) { s.model = "Image-Model"; }, Kind::Invalid},
        {"engine_options not an object", [](DeploymentSpec& s) { s.engine_options = json::array(); }, Kind::Invalid},
        {"container backend", [](DeploymentSpec& s) { s.engine_options["llamacpp_backend"] = "halobox"; }, Kind::Invalid},
        {"system backend", [](DeploymentSpec& s) { s.engine_options["llamacpp_backend"] = "system"; }, Kind::Invalid},
        {"a default backend of system", [](DeploymentSpec& s) {
             s.engine_options = json::object();
             s.model = "System-Default-Model";
         }, Kind::Invalid},
        {"--rpc in llamacpp_args", [](DeploymentSpec& s) { s.engine_options["llamacpp_args"] = "--rpc=x:1"; }, Kind::Invalid},
        {"unknown node", [](DeploymentSpec& s) { s.nodes = {"node-b", "node-z"}; }, Kind::Invalid},
        {"duplicate node", [](DeploymentSpec& s) { s.nodes = {"node-b", "node-b"}; }, Kind::Invalid},
        {"only the coordinator", [](DeploymentSpec& s) { s.nodes = {"node-a"}; }, Kind::Invalid},
        {"no nodes", [](DeploymentSpec& s) { s.nodes = {}; }, Kind::Invalid},
    };
    for (const auto& c : cases) {
        DeploymentSpec s = spec();
        c.change(s);
        Kind kind = Kind::Conflict;
        const std::string error = rejection([&] { f.manager->deploy(s); }, &kind);
        check(!error.empty() && kind == c.kind, c.desc);
    }

    f.manager->deploy(spec());
    Kind kind = Kind::Invalid;
    check(!rejection([&] { f.manager->deploy(spec()); }, &kind).empty() && kind == Kind::Conflict,
          "a second deployment while one is active is a conflict");
    f.manager->stop("demo");
    f.wait_state("demo", DeploymentState::Stopped);

    f.c->silent = true;
    f.age_past_lease();
    f.registry.expire();
    kind = Kind::Invalid;
    check(rejection([&] { f.manager->deploy(spec()); }, &kind).find("offline") != std::string::npos &&
              kind == Kind::Conflict,
          "an offline node is a conflict");
}

static void test_default_backend_message() {
    Fixture f;
    DeploymentSpec s = spec();
    s.engine_options = json::object();
    s.model = "System-Default-Model";
    const std::string error = rejection([&] { f.manager->deploy(s); });
    check(error.find("default") != std::string::npos &&
              error.find("engine_options.llamacpp_backend") != std::string::npos,
          "a refused default backend says how to choose another");
}

static void test_failed_rpc_start_cleans_up() {
    Fixture f;
    f.c->respond = [](const Operation& op) {
        if (op.type == "rpc_start") return OperationResult{op.id, false, nullptr, "llama.cpp version differs"};
        return OperationResult{op.id, true, {{"stopped", true}}, ""};
    };
    f.manager->deploy(spec());
    check(f.wait_state("demo", DeploymentState::Failed), "a failed rpc_start fails the deployment");
    auto s = *f.manager->status("demo");
    check(s.error.find("node-c") != std::string::npos && s.error.find("version differs") != std::string::npos,
          "the error names the node and its reason");
    check(f.b->count("rpc_stop") == 1 && f.c->count("rpc_stop") == 1, "every started worker gets rpc_stop");
    std::lock_guard<std::mutex> lock(f.fakes.mutex);
    check(f.fakes.loads.empty() && f.fakes.aliases.empty(), "the head is never loaded");
}

static void test_failed_load_cleans_up() {
    Fixture f;
    f.fakes.fail_load = true;
    f.manager->deploy(spec());
    check(f.wait_state("demo", DeploymentState::Failed), "a failed head load fails the deployment");
    check(f.manager->status("demo")->error.find("llama-server exited") != std::string::npos,
          "the error carries the load failure");
    check(f.b->count("rpc_stop") == 1 && f.c->count("rpc_stop") == 1, "every worker gets rpc_stop");
    std::lock_guard<std::mutex> lock(f.fakes.mutex);
    check(f.fakes.unloads.size() == 1 && f.fakes.aliases.empty(), "the partial head is unloaded; no alias is left");
}

static void test_stop_while_preparing() {
    Fixture f;
    std::atomic<bool> hold{true};
    f.c->respond = [&hold](const Operation& op) {
        while (hold && op.type == "rpc_start") std::this_thread::sleep_for(5ms);
        return OperationResult{op.id, true, {{"endpoint", "10.0.0.3:50052"}}, ""};
    };
    f.manager->deploy(spec());
    f.wait_state("demo", DeploymentState::Preparing);
    std::this_thread::sleep_for(100ms);
    const auto started = Clock::now();
    f.manager->stop("demo");
    hold = false;
    check(f.wait_state("demo", DeploymentState::Stopped) && Clock::now() - started < 3s,
          "stopping while preparing ends in stopped promptly");
    check(f.manager->status("demo")->error.empty(), "a requested stop is not an error");
    std::lock_guard<std::mutex> lock(f.fakes.mutex);
    check(f.fakes.loads.empty(), "the head is never loaded");
}

static void test_stop_while_loading() {
    Fixture f;
    f.fakes.block_load = true;
    f.manager->deploy(spec());
    f.wait_state("demo", DeploymentState::Starting);
    f.manager->stop("demo");
    check(f.wait_state("demo", DeploymentState::Stopped), "stopping cancels a head load in progress");
    check(f.b->count("rpc_stop") == 1, "workers are stopped after a cancelled load");
}

static void test_node_lost_while_preparing() {
    Fixture f;
    f.c->silent = true;
    f.manager->deploy(spec());
    f.wait_state("demo", DeploymentState::Preparing);
    std::this_thread::sleep_for(100ms);
    f.age_past_lease();
    check(f.wait_state("demo", DeploymentState::Failed, 2000ms),
          "a node lost while preparing fails the deployment promptly");
    auto s = *f.manager->status("demo");
    check(s.error.find("node-c") != std::string::npos, "the error names the lost node");
    check(s.nodes[2].state == "cleanup_pending" && s.nodes[1].state == "stopped",
          "the lost node is marked cleanup_pending; the others are stopped");
}

static void test_flash_attention_rule() {
    {
        Fixture f;
        f.manager->deploy(spec("rocm"));
        f.wait_state("demo", DeploymentState::Serving);
        auto s = *f.manager->status("demo");
        check(s.backend == "rocm-stable" && s.head_args == "-fa off --rpc 10.0.0.2:50052,10.0.0.3:50052" &&
                  s.notes.size() == 1,
              "ROCm turns flash attention off and says so");
        check(f.b->received()[0].args["backend"] == "rocm-stable", "workers get the resolved backend");
        std::lock_guard<std::mutex> lock(f.fakes.mutex);
        check(f.fakes.loads[0]["options"]["llamacpp_backend"] == "rocm",
              "the head load gets the backend as requested, which it resolves itself");
    }
    {
        Fixture f;
        DeploymentSpec s = spec("rocm");
        s.engine_options["llamacpp_args"] = "--flash-attn on -ngl 99";
        f.manager->deploy(s);
        f.wait_state("demo", DeploymentState::Serving);
        auto st = *f.manager->status("demo");
        check(st.head_args == "--flash-attn on -ngl 99 --rpc 10.0.0.2:50052,10.0.0.3:50052" && st.notes.empty(),
              "a user's own flash attention setting is kept");
    }
}

static void test_unconfirmed_stop() {
    Fixture f;
    f.manager->deploy(spec());
    f.wait_state("demo", DeploymentState::Serving);
    f.c->silent = true;
    f.manager->stop("demo");
    check(f.wait_state("demo", DeploymentState::Stopped, 5000ms), "stop finishes without a confirmation");
    auto s = *f.manager->status("demo");
    check(s.nodes[2].state == "cleanup_pending" && s.nodes[1].state == "stopped",
          "a worker that does not confirm is marked cleanup_pending");
}

static void test_shutdown_stops_the_active_deployment() {
    Fixture f;
    f.manager->deploy(spec());
    f.wait_state("demo", DeploymentState::Serving);
    f.manager->shutdown();
    check(f.manager->status("demo")->state == DeploymentState::Stopped, "shutdown stops the active deployment");
    check(f.b->count("rpc_stop") == 1, "shutdown stops the workers' RPC servers");
    check(!rejection([&] { f.manager->deploy(spec()); }).empty(), "deploy is refused after shutdown");
}

static void test_worker_lost_while_serving() {
    Fixture f;
    f.manager->deploy(spec());
    f.wait_state("demo", DeploymentState::Serving);
    f.c->silent = true;
    f.age_past_lease();
    check(f.wait_state("demo", DeploymentState::Failed, 2000ms), "a worker lost while serving fails the deployment");
    auto s = *f.manager->status("demo");
    check(s.error.find("node-c") != std::string::npos && s.error.find("offline") != std::string::npos,
          "the error names the lost node");
    check(s.nodes[2].state == "cleanup_pending" && s.nodes[1].state == "stopped" && f.b->count("rpc_stop") == 1,
          "the remaining worker is stopped; the lost one is cleanup_pending");
    std::lock_guard<std::mutex> lock(f.fakes.mutex);
    check(f.fakes.events == std::vector<std::string>({"remove_alias", "reset", "unload"}),
          "the alias goes first, then the head is reset, then unloaded");
}

static void test_rpc_server_exit_while_serving() {
    Fixture f;
    f.manager->deploy(spec());
    f.wait_state("demo", DeploymentState::Serving);
    std::this_thread::sleep_for(100ms);
    f.c->rpc_running = false;
    check(f.wait_state("demo", DeploymentState::Failed, 2000ms), "an exited RPC server fails the deployment");
    auto s = *f.manager->status("demo");
    check(s.error.find("RPC server on node 'node-c' exited") != std::string::npos, "the error says which server exited");
    check(s.nodes[2].state == "stopped" && f.c->count("rpc_stop") == 1,
          "a reachable worker still gets rpc_stop and ends stopped");
}

static void test_head_unloaded_while_serving() {
    Fixture f;
    f.manager->deploy(spec());
    f.wait_state("demo", DeploymentState::Serving);
    const int loads_before = f.fakes.loads_seen();
    f.fakes.loaded = false;
    check(f.wait_state("demo", DeploymentState::Failed, 2000ms), "a head that is no longer loaded fails the deployment");
    check(f.manager->status("demo")->error.find("no longer loaded") != std::string::npos,
          "the error says the model is no longer loaded");
    std::lock_guard<std::mutex> lock(f.fakes.mutex);
    check(f.fakes.aliases.empty(), "the alias is removed so requests cannot load the model alone");
    check(static_cast<int>(f.fakes.loads.size()) == loads_before, "a failed deployment is not restarted");
}

static void test_normal_stop_does_not_reset_the_head() {
    Fixture f;
    f.manager->deploy(spec());
    f.wait_state("demo", DeploymentState::Serving);
    std::this_thread::sleep_for(100ms);
    f.manager->stop("demo");
    f.wait_state("demo", DeploymentState::Stopped);
    std::lock_guard<std::mutex> lock(f.fakes.mutex);
    check(f.fakes.events == std::vector<std::string>({"remove_alias", "unload"}),
          "a requested stop lets requests finish: no reset");
    check(f.manager->status("demo")->error.empty(), "a requested stop leaves no error");
}

int main() {
    test_happy_path_and_stop();
    test_refusals();
    test_default_backend_message();
    test_failed_rpc_start_cleans_up();
    test_failed_load_cleans_up();
    test_stop_while_preparing();
    test_stop_while_loading();
    test_node_lost_while_preparing();
    test_flash_attention_rule();
    test_unconfirmed_stop();
    test_shutdown_stops_the_active_deployment();
    test_worker_lost_while_serving();
    test_rpc_server_exit_while_serving();
    test_head_unloaded_while_serving();
    test_normal_stop_does_not_reset_the_head();
    std::printf("\n%d passed, %d failed\n", passed, failures);
    return failures == 0 ? 0 : 1;
}
