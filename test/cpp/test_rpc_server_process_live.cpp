// Starts a real ggml-rpc-server from an installed llama.cpp backend. Not run in
// CI because it needs a downloaded backend:
//   LEMONADE_TEST_CACHE_DIR=<lemonade cache dir with bin/llamacpp/...>
//   LEMONADE_TEST_RPC_BACKEND=cpu|vulkan|rocm-stable|... (default: cpu)
//   LEMONADE_TEST_RPC_HOLD_SECONDS=N keeps the server up so a llama-server
//   can be pointed at it with --rpc by hand.
//   LEMONADE_TEST_RPC_SUPERVISOR=1 runs it under lemond's supervisor mode, as on
//   macOS, and LEMONADE_TEST_RPC_PID_FILE=PATH records it there.
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <stdexcept>
#include <string>
#include <thread>
#include <lemon/cluster/rpc_server_process.h>
#include <lemon/utils/path_utils.h>
#include <lemon/utils/process_manager.h>

using lemon::cluster::RpcServerOptions;
using lemon::cluster::RpcServerProcess;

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

static std::string env_or(const char* name, const std::string& fallback) {
    const char* value = std::getenv(name);
    return (value && *value) ? value : fallback;
}

int main() {
    const std::string cache_dir = env_or("LEMONADE_TEST_CACHE_DIR", "");
    if (cache_dir.empty()) {
        std::printf("[SKIP] LEMONADE_TEST_CACHE_DIR is not set\n");
        return 0;
    }
    lemon::utils::set_cache_dir(cache_dir);

    RpcServerOptions options;
    options.backend = env_or("LEMONADE_TEST_RPC_BACKEND", "cpu");
    options.bind_host = "127.0.0.1";
    options.port = lemon::utils::ProcessManager::find_free_port(50052);
    options.use_cache = true;
    options.use_supervisor = env_or("LEMONADE_TEST_RPC_SUPERVISOR", options.use_supervisor ? "1" : "0") == "1";
    options.pid_file = env_or("LEMONADE_TEST_RPC_PID_FILE", "");

    RpcServerProcess server;
    try {
        server.start(options);
    } catch (const std::exception& e) {
        std::printf("start failed: %s\n", e.what());
    }
    check(server.running(), "server is running after start");
    check(server.endpoint() == "127.0.0.1:" + std::to_string(options.port), "endpoint is host:port");
    check(server.pid() > 0, "server has a PID");
    std::printf("endpoint %s, PID %d\n", server.endpoint().c_str(), server.pid());

    bool second_start_refused = false;
    try {
        server.start(options);
    } catch (const std::runtime_error&) {
        second_start_refused = true;
    }
    check(second_start_refused && server.running(), "second start is refused and keeps the server");

    const int hold = std::atoi(env_or("LEMONADE_TEST_RPC_HOLD_SECONDS", "0").c_str());
    if (hold > 0) {
        std::printf("holding for %d seconds\n", hold);
        std::fflush(stdout);
        std::this_thread::sleep_for(std::chrono::seconds(hold));
        check(server.running(), "server is still running after the hold");
    }

    const int pid = server.pid();
    server.stop();
    check(!server.running() && server.endpoint().empty() && server.pid() == 0, "stop clears the server");
    check(lemon::utils::ProcessManager::find_free_port(options.port) == options.port,
          "port is free after stop");
    std::printf("stopped PID %d\n", pid);
    server.stop();
    check(!server.running(), "second stop is safe");

    std::printf("\n%d passed, %d failed\n", passed, failures);
    return failures == 0 ? 0 : 1;
}
