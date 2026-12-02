#include "lemon/cluster/rpc_server_process.h"

#include <chrono>
#include <filesystem>
#include <stdexcept>
#include <thread>
#include "lemon/backends/backend_utils.h"
#include "lemon/backends/llamacpp/llamacpp.h"
#include "lemon/backends/llamacpp/llamacpp_runtime_env.h"
#include "lemon/backends/llamacpp/llamacpp_server.h"
#include "lemon/cluster/child_supervisor.h"
#include "lemon/cluster/pid_file.h"
#include "lemon/runtime_config.h"
#include "lemon/utils/aixlog.hpp"
#include "lemon/utils/path_utils.h"

#ifdef _WIN32
    #include <winsock2.h>
    #include <ws2tcpip.h>
#else
    #include <netdb.h>
    #include <sys/socket.h>
    #include <unistd.h>
#endif

namespace fs = std::filesystem;

namespace lemon {
namespace cluster {

namespace {

#ifdef _WIN32
constexpr const char* kExeSuffix = ".exe";
#else
constexpr const char* kExeSuffix = "";
#endif

bool is_wildcard_host(const std::string& host) {
    return host.empty() || host == "0.0.0.0" || host == "::" || host == "[::]" || host == "*";
}

// A bare connect and close is harmless to ggml-rpc-server: it logs the
// connection and keeps serving.
bool port_accepts_connections(const std::string& host, int port) {
#ifdef _WIN32
    static const bool winsock_ready = [] {
        WSADATA wsa_data;
        return WSAStartup(MAKEWORD(2, 2), &wsa_data) == 0;
    }();
    if (!winsock_ready) return false;
#endif
    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    addrinfo* results = nullptr;
    if (getaddrinfo(host.c_str(), std::to_string(port).c_str(), &hints, &results) != 0) {
        return false;
    }
    bool connected = false;
    for (addrinfo* ai = results; ai && !connected; ai = ai->ai_next) {
#ifdef _WIN32
        SOCKET sock = ::socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
        if (sock == INVALID_SOCKET) continue;
        connected = ::connect(sock, ai->ai_addr, static_cast<int>(ai->ai_addrlen)) == 0;
        ::closesocket(sock);
#else
        int sock = ::socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
        if (sock < 0) continue;
        connected = ::connect(sock, ai->ai_addr, ai->ai_addrlen) == 0;
        ::close(sock);
#endif
    }
    freeaddrinfo(results);
    return connected;
}

std::string resolve_binary(const std::string& backend) {
    if (backend == "system") {
        for (const char* name : {"ggml-rpc-server", "rpc-server"}) {
            std::string path = utils::find_executable_in_path(std::string(name) + kExeSuffix);
            if (!path.empty()) return path;
        }
        throw std::runtime_error("ggml-rpc-server not found in PATH for the system llama.cpp backend");
    }
    const std::string llama_server =
        backends::BackendUtils::get_backend_binary_path(*backends::llamacpp::spec(), backend);
    const std::string dir = utils::path_to_utf8(utils::path_from_utf8(llama_server).parent_path());
    std::string path = find_rpc_server_binary(dir);
    if (path.empty()) {
        throw std::runtime_error("ggml-rpc-server not found next to llama-server in " + dir +
                                 " (llamacpp:" + backend + ")");
    }
    return path;
}

bool inherit_output() {
    const RuntimeConfig* config = RuntimeConfig::global();
    const std::string level = config ? config->log_level() : "info";
    return level == "info" || level == "debug" || level == "trace";
}

} // namespace

std::string validate_rpc_server_options(const RpcServerOptions& options) {
    if (options.backend.empty() || options.backend == "auto" || options.backend == "rocm") {
        return "RPC server needs a resolved llama.cpp backend (e.g. rocm-stable, vulkan), got '" +
               options.backend + "'";
    }
    if (backends::llamacpp::descriptor.container_for(options.backend)) {
        return "RPC server is not supported for the container backend llamacpp:" + options.backend;
    }
    if (is_wildcard_host(options.bind_host)) {
        return "RPC server must bind to one specific address, not '" + options.bind_host + "'";
    }
    if (options.port < 1 || options.port > 65535) {
        return "RPC server port must be between 1 and 65535, got " + std::to_string(options.port);
    }
    if (options.ready_timeout_seconds < 1) {
        return "RPC server ready timeout must be at least 1 second";
    }
    return "";
}

std::vector<std::string> build_rpc_server_args(const RpcServerOptions& options) {
    std::vector<std::string> args = {"-H", options.bind_host, "-p", std::to_string(options.port)};
    if (!options.device.empty()) {
        args.push_back("-d");
        args.push_back(options.device);
    }
    if (options.use_cache) {
        args.push_back("-c");
    }
    return args;
}

std::vector<std::string> supervised_command(const std::string& lemond, const std::string& pid_file,
                                            const std::string& program,
                                            const std::vector<std::string>& args) {
    std::vector<std::string> command = {lemond, kSuperviseChildFlag};
    if (!pid_file.empty()) {
        command.push_back("--pid-file");
        command.push_back(pid_file);
    }
    command.push_back("--");
    command.push_back(program);
    command.insert(command.end(), args.begin(), args.end());
    return command;
}

std::string find_rpc_server_binary(const std::string& dir) {
    const fs::path base = utils::path_from_utf8(dir);
    for (const char* name : {"ggml-rpc-server", "rpc-server"}) {
        const fs::path candidate = base / (std::string(name) + kExeSuffix);
        std::error_code ec;
        if (fs::is_regular_file(candidate, ec)) {
            return utils::path_to_utf8(candidate);
        }
    }
    return "";
}

RpcServerProcess::~RpcServerProcess() {
    stop();
}

void RpcServerProcess::start(const RpcServerOptions& options) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (process_ && process_->running()) {
        throw std::runtime_error("RPC server is already running at " + endpoint_);
    }
    stop_locked();

    std::string error = validate_rpc_server_options(options);
    if (!error.empty()) {
        throw std::invalid_argument(error);
    }

    const std::string binary = resolve_binary(options.backend);

    ServerCommand command;
    command.program = binary;
    command.args = build_rpc_server_args(options);
    if (options.use_supervisor) {
        const std::string lemond = utils::path_to_utf8(
            utils::path_from_utf8(utils::get_executable_dir()) / (std::string("lemond") + kExeSuffix));
        std::vector<std::string> wrapped = supervised_command(lemond, options.pid_file, binary, command.args);
        command.program = wrapped.front();
        command.args.assign(wrapped.begin() + 1, wrapped.end());
    }
    command.env = backends::llamacpp::build_llamacpp_env(options.backend, binary, options.device);
    if (options.use_cache) {
        command.env.push_back(
            {"LLAMA_CACHE", utils::path_to_utf8(utils::path_from_utf8(utils::get_cache_dir()) / "rpc-cache")});
    }
    command.port = options.port;

    std::string working_dir;
#ifdef _WIN32
    working_dir = utils::path_to_utf8(fs::absolute(utils::path_from_utf8(binary)).parent_path());
#endif

    const std::string host_part = options.bind_host.find(':') != std::string::npos
        ? "[" + options.bind_host + "]" : options.bind_host;
    const std::string endpoint = host_part + ":" + std::to_string(options.port);

    LOG(INFO, "RpcServer") << "Starting " << binary << " on " << endpoint
                           << " (llamacpp:" << options.backend << ")" << std::endl;
    process_ = std::make_unique<NativeProcess>(ProcessOutput{inherit_output(), true}, working_dir);
    process_->start(command);

    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::seconds(options.ready_timeout_seconds);
    while (true) {
        if (!process_->running()) {
            process_.reset();
            throw std::runtime_error("ggml-rpc-server exited before listening on " + endpoint +
                                     "; see the log for its output");
        }
        if (port_accepts_connections(options.bind_host, options.port)) {
            break;
        }
        if (std::chrono::steady_clock::now() >= deadline) {
            process_.reset();
            throw std::runtime_error("ggml-rpc-server did not listen on " + endpoint + " within " +
                                     std::to_string(options.ready_timeout_seconds) + " seconds");
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }

    endpoint_ = endpoint;
    pid_file_ = options.pid_file;
    // The supervisor records the server's own pid; without it, record it here.
    if (!options.use_supervisor) {
        write_pid_file(pid_file_, process_->handle().pid, binary);
    }
    LOG(INFO, "RpcServer") << "Ready on " << endpoint_ << " (PID " << process_->handle().pid << ")"
                           << std::endl;
}

void RpcServerProcess::stop() {
    std::lock_guard<std::mutex> lock(mutex_);
    stop_locked();
}

void RpcServerProcess::stop_locked() {
    if (process_) {
        process_->stop();
        process_.reset();
    }
    remove_pid_file(pid_file_);
    pid_file_.clear();
    endpoint_.clear();
}

bool RpcServerProcess::running() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return process_ && process_->running();
}

std::string RpcServerProcess::endpoint() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return endpoint_;
}

int RpcServerProcess::pid() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return process_ ? process_->handle().pid : 0;
}

} // namespace cluster
} // namespace lemon
