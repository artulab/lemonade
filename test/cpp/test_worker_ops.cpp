#include <atomic>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
#include <lemon/cluster/pid_file.h>
#include <lemon/cluster/worker_ops.h>
#include <lemon/utils/process_manager.h>

namespace fs = std::filesystem;
using namespace std::chrono_literals;
using lemon::json;
using lemon::cluster::RpcServer;
using lemon::cluster::RpcServerOptions;
using lemon::cluster::WorkerOps;
using lemon::cluster::WorkerOpsDeps;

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

struct FakeState {
    int installs = 0;
    int starts = 0;
    int stops = 0;
    std::vector<int> ports_tried;
    std::string installed_version = "b100";
    int failing_starts = 0;      // the first N starts fail as if the port were taken
    bool crashed = false;        // the running server reports running() == false
    std::atomic<bool> install_blocks{false};
    std::atomic<bool> install_was_cancelled{false};
    RpcServerOptions last_options;
};

class FakeRpcServer : public RpcServer {
public:
    explicit FakeRpcServer(FakeState& state) : state_(state) {}
    void start(const RpcServerOptions& options) override {
        state_.ports_tried.push_back(options.port);
        if (state_.failing_starts > 0) {
            --state_.failing_starts;
            throw std::runtime_error("address already in use");
        }
        ++state_.starts;
        state_.last_options = options;
        endpoint_ = options.bind_host + ":" + std::to_string(options.port);
        running_ = true;
    }
    void stop() override {
        if (running_) ++state_.stops;
        running_ = false;
    }
    bool running() const override { return running_ && !state_.crashed; }
    std::string endpoint() const override { return endpoint_; }
    int pid() const override { return running_ ? 4242 : 0; }

private:
    FakeState& state_;
    std::string endpoint_;
    bool running_ = false;
};

static WorkerOpsDeps deps(FakeState& state, const std::string& pid_file = "") {
    WorkerOpsDeps d;
    d.install_backend = [&state](const std::string&, const std::function<bool()>& cancelled) {
        ++state.installs;
        while (state.install_blocks && !cancelled()) std::this_thread::sleep_for(5ms);
        if (cancelled()) {
            state.install_was_cancelled = true;
            throw std::runtime_error("download cancelled");
        }
    };
    d.installed_version = [&state](const std::string&) { return state.installed_version; };
    d.make_rpc_server = [&state] { return std::make_unique<FakeRpcServer>(state); };
    d.free_port = [](int start) { return start; };
    d.pid_file = pid_file;
    return d;
}

static json start_args() {
    return {{"backend", "vulkan"}, {"version", "b100"}, {"bind_host", "10.0.0.5"}};
}

template <typename F>
static std::string error_of(F f) {
    try {
        f();
    } catch (const std::exception& e) {
        return e.what();
    }
    return "";
}

static void test_start_status_stop() {
    FakeState state;
    WorkerOps ops(deps(state));
    check(ops.status() == json{{"processes", json::array()}}, "status starts empty");

    json started = ops.rpc_start(start_args());
    check(started["endpoint"] == "10.0.0.5:50052" && started["pid"] == 4242,
          "rpc_start returns the endpoint and pid");
    check(state.installs == 1 && state.last_options.backend == "vulkan" &&
              state.last_options.bind_host == "10.0.0.5" && !state.last_options.use_cache,
          "the backend is installed and the server started with the requested options");

    json status = ops.status()["processes"];
    check(status.size() == 1 && status[0]["type"] == "rpc_start" && status[0]["running"] == true &&
              status[0]["endpoint"] == "10.0.0.5:50052" && status[0]["backend"] == "vulkan",
          "status lists the running server");

    check(ops.rpc_stop({}) == json{{"stopped", true}} && state.stops == 1, "rpc_stop stops it");
    check(ops.rpc_stop({}) == json{{"stopped", false}} && state.stops == 1, "rpc_stop is safe to repeat");
    check(ops.status()["processes"].empty(), "status is empty after stop");
}

static void test_refusals() {
    FakeState state;
    WorkerOps ops(deps(state));
    state.installed_version = "b99";
    std::string error = error_of([&] { ops.rpc_start(start_args()); });
    check(error.find("b99") != std::string::npos && error.find("b100") != std::string::npos &&
              state.starts == 0,
          "a version mismatch is refused, naming both versions, before anything starts");

    state.installed_version = "b100";
    json system = start_args();
    system["backend"] = "system";
    check(error_of([&] { ops.rpc_start(system); }).find("system") != std::string::npos &&
              state.installs == 1,
          "the system backend is refused before installing");

    json missing = start_args();
    missing.erase("bind_host");
    check(error_of([&] { ops.rpc_start(missing); }).find("bind_host") != std::string::npos,
          "a missing argument is refused");
}

static void test_repeated_start() {
    FakeState state;
    WorkerOps ops(deps(state));
    json first = ops.rpc_start(start_args());
    json again = ops.rpc_start(start_args());
    check(again == first && state.starts == 1, "the same start while running returns the running server");

    json other = start_args();
    other["backend"] = "rocm-stable";
    check(error_of([&] { ops.rpc_start(other); }).find("stop it first") != std::string::npos &&
              state.starts == 1,
          "a different start while running is refused");

    state.crashed = true;
    check(ops.status()["processes"][0]["running"] == false, "a server that exited shows running: false");
    ops.rpc_start(other);
    state.crashed = false;
    check(state.starts == 2 && state.last_options.backend == "rocm-stable",
          "a start after the server exited starts a new one");
}

static void test_port_retry() {
    FakeState state;
    state.failing_starts = 2;
    WorkerOps ops(deps(state));
    json started = ops.rpc_start(start_args());
    check(state.ports_tried == std::vector<int>({50052, 50053, 50054}) &&
              started["endpoint"] == "10.0.0.5:50054",
          "a taken port is retried on the next one");

    FakeState hopeless;
    hopeless.failing_starts = 5;
    WorkerOps ops2(deps(hopeless));
    check(!error_of([&] { ops2.rpc_start(start_args()); }).empty() && hopeless.ports_tried.size() == 3,
          "starting gives up after three ports");
}

static void test_stop_all_and_shutdown() {
    FakeState state;
    WorkerOps ops(deps(state));
    ops.rpc_start(start_args());
    ops.stop_all("lost the coordinator");
    check(state.stops == 1 && ops.status()["processes"].empty(), "stop_all stops the server");

    state.install_blocks = true;
    std::thread starter([&] { error_of([&] { ops.rpc_start(start_args()); }); });
    std::this_thread::sleep_for(50ms);
    ops.stop_all("lost the coordinator");
    starter.join();
    check(state.install_was_cancelled && state.starts == 1, "stop_all cancels a start that is installing");

    state.install_blocks = false;
    ops.shutdown();
    check(error_of([&] { ops.rpc_start(start_args()); }).find("stopping") != std::string::npos,
          "starts are refused after shutdown");
}

static void test_pid_file() {
    const fs::path dir = fs::temp_directory_path() / "lemonade_worker_ops_test";
    fs::remove_all(dir);
    fs::create_directories(dir);
    const std::string pid_file = (dir / "rpc-server.pid").string();

    check(!lemon::cluster::stop_stale_process(pid_file), "no pid file: nothing to stop");

    lemon::cluster::write_pid_file(pid_file, 999999999, "/no/such/program");
    check(!lemon::cluster::stop_stale_process(pid_file) && !fs::exists(pid_file),
          "a pid file for a dead process is removed without stopping anything");

#ifndef _WIN32
    auto sleeper = lemon::utils::ProcessManager::start_process("sleep", {"300"});
    std::this_thread::sleep_for(100ms);
    const std::string executable = lemon::cluster::process_executable(sleeper.pid);
    check(!executable.empty(), "process_executable finds a running process's executable");

    lemon::cluster::write_pid_file(pid_file, sleeper.pid, "/usr/bin/not-sleep");
    check(!lemon::cluster::stop_stale_process(pid_file) &&
              lemon::utils::ProcessManager::is_running(sleeper),
          "a process running another executable is left alone");

    lemon::cluster::write_pid_file(pid_file, sleeper.pid, executable);
    FakeState state;
    {
        WorkerOps ops(deps(state, pid_file));
    }
    std::this_thread::sleep_for(100ms);
    check(!lemon::utils::ProcessManager::is_running(sleeper) && !fs::exists(pid_file),
          "a new WorkerOps stops a server a previous lemond left running");
    lemon::utils::ProcessManager::kill_process(sleeper);
#endif
    fs::remove_all(dir);
}

int main() {
    test_start_status_stop();
    test_refusals();
    test_repeated_start();
    test_port_retry();
    test_stop_all_and_shutdown();
    test_pid_file();
    std::printf("\n%d passed, %d failed\n", passed, failures);
    return failures == 0 ? 0 : 1;
}
