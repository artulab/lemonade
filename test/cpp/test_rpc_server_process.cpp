#include <cstdio>
#include <filesystem>
#include <fstream>
#include <stdexcept>
#include <string>
#include <vector>
#include <lemon/cluster/rpc_server_process.h>

namespace fs = std::filesystem;
using lemon::cluster::build_rpc_server_args;
using lemon::cluster::find_rpc_server_binary;
using lemon::cluster::RpcServerOptions;
using lemon::cluster::RpcServerProcess;
using lemon::cluster::validate_rpc_server_options;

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

#ifdef _WIN32
static const std::string kExe = ".exe";
#else
static const std::string kExe = "";
#endif

static RpcServerOptions valid_options() {
    RpcServerOptions o;
    o.backend = "vulkan";
    o.bind_host = "192.168.1.20";
    o.port = 50052;
    return o;
}

static void test_validation() {
    check(validate_rpc_server_options(valid_options()).empty(), "valid options pass");

    for (const char* backend : {"", "auto", "rocm"}) {
        RpcServerOptions o = valid_options();
        o.backend = backend;
        check(!validate_rpc_server_options(o).empty(), "unresolved backend is refused");
    }
    for (const char* backend : {"nathanw", "halobox"}) {
        RpcServerOptions o = valid_options();
        o.backend = backend;
        check(validate_rpc_server_options(o).find("container") != std::string::npos,
              "container backend is refused");
    }
    for (const char* host : {"", "0.0.0.0", "::", "[::]", "*"}) {
        RpcServerOptions o = valid_options();
        o.bind_host = host;
        check(validate_rpc_server_options(o).find("specific address") != std::string::npos,
              "wildcard bind address is refused");
    }
    for (int port : {0, -1, 65536}) {
        RpcServerOptions o = valid_options();
        o.port = port;
        check(!validate_rpc_server_options(o).empty(), "out-of-range port is refused");
    }
}

static void test_args() {
    RpcServerOptions o = valid_options();
    check(build_rpc_server_args(o) == std::vector<std::string>{"-H", "192.168.1.20", "-p", "50052"},
          "base arguments are host and port");

    o.device = "ROCm0,ROCm1";
    o.use_cache = true;
    check(build_rpc_server_args(o) ==
              std::vector<std::string>{"-H", "192.168.1.20", "-p", "50052", "-d", "ROCm0,ROCm1", "-c"},
          "device and cache add -d and -c");
}

static void touch(const fs::path& p) {
    std::ofstream(p).put('\n');
}

static void test_binary_lookup() {
    const fs::path dir = fs::temp_directory_path() / "lemonade_rpc_lookup_test";
    fs::remove_all(dir);
    fs::create_directories(dir);

    check(find_rpc_server_binary(dir.string()).empty(), "no binary returns empty");

    touch(dir / ("rpc-server" + kExe));
    check(fs::path(find_rpc_server_binary(dir.string())).filename() == "rpc-server" + kExe,
          "falls back to the pre-rename rpc-server");

    touch(dir / ("ggml-rpc-server" + kExe));
    check(fs::path(find_rpc_server_binary(dir.string())).filename() == "ggml-rpc-server" + kExe,
          "prefers ggml-rpc-server");

    fs::remove_all(dir);
}

static void test_process_without_start() {
    RpcServerProcess p;
    check(!p.running() && p.endpoint().empty() && p.pid() == 0, "fresh process is idle");
    p.stop();
    p.stop();
    check(!p.running(), "stop is safe without start");

    RpcServerOptions o = valid_options();
    o.bind_host = "0.0.0.0";
    bool threw = false;
    try {
        p.start(o);
    } catch (const std::invalid_argument&) {
        threw = true;
    }
    check(threw && !p.running() && p.endpoint().empty(), "invalid options throw before starting");
}

int main() {
    test_validation();
    test_args();
    test_binary_lookup();
    test_process_without_start();
    std::printf("\n%d passed, %d failed\n", passed, failures);
    return failures == 0 ? 0 : 1;
}
