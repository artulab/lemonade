#include "lemon_cli/cluster_commands.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <csignal>
#include <iostream>
#include <regex>
#include <string>
#include <thread>
#include <vector>

#include <CLI/CLI.hpp>
#include <nlohmann/json.hpp>

#include "lemon_cli/lemonade_client.h"

#ifdef _WIN32
    #include <windows.h>
#endif

namespace lemon_cli {

namespace {

using json = nlohmann::json;

const std::regex kNameRule("^[A-Za-z0-9._-]{1,64}$");
const char* kNotCoordinator =
    "is not a cluster coordinator (start lemond with --role coordinator)";

std::atomic<bool> g_interrupted{false};

#ifdef _WIN32
BOOL WINAPI console_ctrl_handler(DWORD ctrl_type) {
    if (ctrl_type == CTRL_C_EVENT || ctrl_type == CTRL_BREAK_EVENT) {
        g_interrupted = true;
        return TRUE;
    }
    return FALSE;
}
#else
void sigint_handler(int) {
    g_interrupted = true;
}
#endif

class InterruptGuard {
public:
    InterruptGuard() {
        g_interrupted = false;
#ifdef _WIN32
        SetConsoleCtrlHandler(console_ctrl_handler, TRUE);
#else
        std::signal(SIGINT, sigint_handler);
#endif
    }
    ~InterruptGuard() {
#ifdef _WIN32
        SetConsoleCtrlHandler(console_ctrl_handler, FALSE);
#else
        std::signal(SIGINT, SIG_DFL);
#endif
    }
};

bool valid_name(const std::string& name) {
    return std::regex_match(name, kNameRule);
}

std::string server_label(const std::string& host, int port) {
    return (host.empty() ? "localhost" : host) + ":" + std::to_string(port);
}

std::string error_code(const lemonade::HttpError& e) {
    try {
        const json body = json::parse(e.response_body());
        if (body.contains("error") && body["error"].is_object()) {
            return body["error"].value("code", "");
        }
    } catch (const json::exception&) {
    }
    return "";
}

// A coordinator answers its own 404s with an error code; anything else never
// registered the cluster routes.
int report_error(const lemonade::HttpError& e, const std::string& not_found_message = "") {
    if (e.status_code() == 404) {
        const std::string code = error_code(e);
        if (code.empty()) {
            std::cerr << "Error: the server " << kNotCoordinator << "." << std::endl;
            return 1;
        }
        if (!not_found_message.empty()) {
            std::cerr << "Error: " << not_found_message << std::endl;
            return 1;
        }
    }
    std::cerr << "Error: " << lemonade::extract_server_error_message(e) << std::endl;
    return 1;
}

int report_error(const std::exception& e) {
    std::cerr << "Error: " << e.what() << std::endl;
    return 1;
}

void print_table(const std::vector<std::string>& header,
                 const std::vector<std::vector<std::string>>& rows) {
    std::vector<size_t> widths(header.size());
    for (size_t i = 0; i < header.size(); ++i) {
        widths[i] = header[i].size();
        for (const auto& row : rows) {
            widths[i] = std::max(widths[i], row[i].size());
        }
    }
    auto print_row = [&](const std::vector<std::string>& row) {
        std::string line;
        for (size_t i = 0; i < row.size(); ++i) {
            line += row[i];
            if (i + 1 < row.size()) {
                line += std::string(widths[i] - row[i].size() + 2, ' ');
            }
        }
        std::cout << line << std::endl;
    };
    print_row(header);
    for (const auto& row : rows) {
        print_row(row);
    }
}

std::string or_dash(const std::string& value) {
    return value.empty() ? "-" : value;
}

std::string rpc_server_of(const json& node) {
    if (node.value("local", false)) {
        return "-";
    }
    const json& status = node.contains("status") ? node["status"] : json::object();
    if (!status.contains("processes") || !status["processes"].is_array()) {
        return "-";
    }
    for (const auto& p : status["processes"]) {
        if (p.is_object() && p.value("type", "") == "rpc_start") {
            return p.value("running", false) ? p.value("endpoint", "running") : "exited";
        }
    }
    return "-";
}

json get_deployment(const lemonade::LemonadeClient& client, const std::string& name) {
    return json::parse(client.make_request("/internal/cluster/deployments/" + name));
}

bool sleep_unless_interrupted(std::chrono::milliseconds total) {
    const auto step = std::chrono::milliseconds(100);
    for (auto waited = std::chrono::milliseconds(0); waited < total; waited += step) {
        if (g_interrupted) {
            return false;
        }
        std::this_thread::sleep_for(step);
    }
    return !g_interrupted;
}

// Prints each state the deployment passes through and returns its final status,
// or null when Ctrl-C stops the following.
json follow(const lemonade::LemonadeClient& client, const std::string& name, json status,
            const std::vector<std::string>& final_states, bool show_first_state) {
    InterruptGuard guard;
    std::string last_state = show_first_state ? "" : status.value("state", "");
    int failures = 0;
    while (true) {
        const std::string state = status.value("state", "");
        if (state != last_state) {
            std::cout << "  " << state << std::endl;
            last_state = state;
        }
        if (std::find(final_states.begin(), final_states.end(), state) != final_states.end()) {
            return status;
        }
        if (!sleep_unless_interrupted(std::chrono::seconds(1))) {
            std::cout << "\nStopped following. The deployment continues on the server." << std::endl;
            std::cout << "Check it:  lemonade cluster status " << name << std::endl;
            std::cout << "Stop it:   lemonade cluster stop " << name << std::endl;
            return nullptr;
        }
        try {
            status = get_deployment(client, name);
            failures = 0;
        } catch (const lemonade::HttpError&) {
            throw;
        } catch (const std::exception&) {
            if (++failures >= 5) {
                throw;
            }
        }
    }
}

} // namespace

ClusterCommands::ClusterCommands(CLI::App& app) {
    cluster_cmd_ = app.add_subcommand("cluster", "Manage a cluster of lemond nodes (experimental)")
                       ->group("Server");
    cluster_cmd_->footer(
        "Run these against a lemond started with --role coordinator. They need the admin key\n"
        "(LEMONADE_ADMIN_API_KEY) when the server sets one.");

    token_cmd_ = cluster_cmd_->add_subcommand("token", "Create or revoke join tokens")->group("Subcommands");
    token_create_cmd_ = token_cmd_->add_subcommand("create", "Create a token that workers join with")
                            ->group("Subcommands");
    token_create_cmd_->add_option("--ttl", ttl_seconds_, "Seconds the token stays valid (default: never expires)")
        ->type_name("SECONDS")
        ->check(CLI::NonNegativeNumber);
    token_create_cmd_->add_flag("--json", json_output_, "Output the token as JSON");
    token_revoke_cmd_ = token_cmd_->add_subcommand("revoke", "Stop new workers from joining with a token")
                            ->group("Subcommands");
    token_revoke_cmd_->add_option("token", token_, "The join token")->required()->type_name("TOKEN");

    nodes_cmd_ = cluster_cmd_->add_subcommand("nodes", "List the coordinator and its workers")->group("Subcommands");
    nodes_cmd_->add_flag("--json", json_output_, "Output the nodes as JSON");

    deploy_cmd_ = cluster_cmd_->add_subcommand("deploy", "Run one model across cluster nodes")->group("Subcommands");
    deploy_cmd_->add_option("model", model_, "A llama.cpp model registered on the coordinator")
        ->required()
        ->type_name("MODEL");
    deploy_cmd_->add_option("--nodes", nodes_, "Comma-separated node names; at least one worker")
        ->required()
        ->delimiter(',')
        ->type_name("NODES");
    deploy_cmd_->add_option("--ctx-size", ctx_size_, "Context size")
        ->required()
        ->type_name("SIZE")
        ->check(CLI::PositiveNumber);
    deploy_cmd_->add_option("--name", name_, "Deployment name (default: the model name)")->type_name("NAME");
    deploy_cmd_->add_option("--llamacpp", llamacpp_backend_, "llama.cpp backend on every node (e.g. vulkan, rocm)")
        ->type_name("BACKEND");
    deploy_cmd_->add_option("--llamacpp-args", llamacpp_args_, "Extra llama-server arguments for the coordinator")
        ->type_name("ARGS");
    deploy_cmd_->add_flag("--no-rpc-cache", no_rpc_cache_, "Do not cache model tensors on the workers");
    deploy_cmd_->add_flag("--no-wait", no_wait_, "Return once the server accepts the deployment");
    deploy_cmd_->footer("The model is served as cluster.<name>.");

    status_cmd_ = cluster_cmd_->add_subcommand("status", "Show a deployment")->group("Subcommands");
    status_cmd_->add_option("name", name_, "Deployment name")->required()->type_name("NAME");
    status_cmd_->add_flag("--json", json_output_, "Output the deployment as JSON");

    stop_cmd_ = cluster_cmd_->add_subcommand("stop", "Stop a deployment")->group("Subcommands");
    stop_cmd_->add_option("name", name_, "Deployment name")->required()->type_name("NAME");
    stop_cmd_->add_flag("--no-wait", no_wait_, "Return once the server accepts the stop");
}

bool ClusterCommands::selected() const {
    return cluster_cmd_->count() > 0;
}

int ClusterCommands::run(const lemonade::LemonadeClient& client, const std::string& host, int port,
                         bool is_ssl) const {
    if (token_create_cmd_->count() > 0) return token_create(client, host, port, is_ssl);
    if (token_revoke_cmd_->count() > 0) return token_revoke(client);
    if (token_cmd_->count() > 0) {
        std::cout << token_cmd_->help() << std::endl;
        return 0;
    }
    if (nodes_cmd_->count() > 0) return nodes(client);
    if (deploy_cmd_->count() > 0) return deploy(client);
    if (status_cmd_->count() > 0) return status(client);
    if (stop_cmd_->count() > 0) return stop(client);
    std::cout << cluster_cmd_->help() << std::endl;
    return 0;
}

int ClusterCommands::token_create(const lemonade::LemonadeClient& client, const std::string& host,
                                  int port, bool is_ssl) const {
    json body = json::object();
    if (ttl_seconds_ > 0) {
        body["ttl_seconds"] = ttl_seconds_;
    }
    json result;
    try {
        result = json::parse(client.make_request("/internal/cluster/tokens", "POST", body.dump(),
                                                 "application/json"));
    } catch (const lemonade::HttpError& e) {
        return report_error(e);
    } catch (const std::exception& e) {
        return report_error(e);
    }
    if (json_output_) {
        std::cout << result.dump(2) << std::endl;
        return 0;
    }

    const std::string token = result.value("token", "");
    const bool loopback = host.empty() || host == "localhost" || host == "0.0.0.0" ||
                          host.rfind("127.", 0) == 0 || host == "::1";
    const std::string controller = std::string(is_ssl ? "https://" : "http://") +
                                   (loopback ? "<coordinator-address>" : host) + ":" +
                                   std::to_string(port);

    std::cout << "Join token: " << token << std::endl;
    if (result["expires_in_seconds"].is_number()) {
        std::cout << "Expires in: " << result["expires_in_seconds"].get<long long>() << " seconds" << std::endl;
    } else {
        std::cout << "Expires:    never (revoke with 'lemonade cluster token revoke')" << std::endl;
    }
    std::cout << "\nStart a worker on another machine:" << std::endl;
#ifdef _WIN32
    std::cout << "  $env:LEMONADE_CLUSTER_JOIN_TOKEN=\"" << token << "\"" << std::endl;
    std::cout << "  lemond --role worker --controller " << controller << " --name <node-name>" << std::endl;
#else
    std::cout << "  LEMONADE_CLUSTER_JOIN_TOKEN=" << token << " \\" << std::endl;
    std::cout << "    lemond --role worker --controller " << controller << " --name <node-name>" << std::endl;
#endif
    return 0;
}

int ClusterCommands::token_revoke(const lemonade::LemonadeClient& client) const {
    try {
        client.make_request("/internal/cluster/tokens/revoke", "POST", json{{"token", token_}}.dump(),
                            "application/json");
    } catch (const lemonade::HttpError& e) {
        return report_error(e, "no live join token matches.");
    } catch (const std::exception& e) {
        return report_error(e);
    }
    std::cout << "Token revoked. Workers that already joined keep working." << std::endl;
    return 0;
}

int ClusterCommands::nodes(const lemonade::LemonadeClient& client) const {
    json result;
    try {
        result = json::parse(client.make_request("/internal/cluster/nodes"));
    } catch (const lemonade::HttpError& e) {
        return report_error(e);
    } catch (const std::exception& e) {
        return report_error(e);
    }
    if (json_output_) {
        std::cout << result.dump(2) << std::endl;
        return 0;
    }

    std::vector<std::vector<std::string>> rows;
    for (const auto& node : result["nodes"]) {
        const bool local = node.value("local", false);
        rows.push_back({
            node.value("name", ""),
            local ? "coordinator" : "worker",
            or_dash(node.value("address", "")),
            node.value("state", ""),
            node.value("lemonade_version", ""),
            local ? "-" : std::to_string(node.value("seconds_since_heartbeat", 0LL)) + "s ago",
            rpc_server_of(node),
        });
    }
    print_table({"NAME", "ROLE", "ADDRESS", "STATE", "VERSION", "HEARTBEAT", "RPC SERVER"}, rows);
    return 0;
}

int ClusterCommands::deploy(const lemonade::LemonadeClient& client) const {
    std::string name = name_;
    if (name.empty()) {
        if (!valid_name(model_)) {
            std::cerr << "Error: '" << model_ << "' is not a valid deployment name; pass --name "
                      << "(1-64 characters from A-Z, a-z, 0-9, '.', '_' and '-')." << std::endl;
            return 1;
        }
        name = model_;
    }

    json engine_options = {{"rpc_cache", !no_rpc_cache_}};
    if (!llamacpp_backend_.empty()) engine_options["llamacpp_backend"] = llamacpp_backend_;
    if (!llamacpp_args_.empty()) engine_options["llamacpp_args"] = llamacpp_args_;
    const json body = {
        {"name", name},
        {"model", model_},
        {"nodes", nodes_},
        {"ctx_size", ctx_size_},
        {"engine", "llamacpp-rpc"},
        {"engine_options", engine_options},
    };

    json status;
    try {
        status = json::parse(client.make_request("/internal/cluster/deployments", "POST", body.dump(),
                                                 "application/json"));
    } catch (const lemonade::HttpError& e) {
        return report_error(e);
    } catch (const std::exception& e) {
        return report_error(e);
    }

    const std::string alias = status.value("alias", "cluster." + name);
    std::cout << "Deploying " << model_ << " as " << alias << std::endl;
    if (no_wait_) {
        std::cout << "Follow it with: lemonade cluster status " << name << std::endl;
        return 0;
    }

    try {
        status = follow(client, name, status, {"serving", "failed", "stopped"}, true);
    } catch (const lemonade::HttpError& e) {
        return report_error(e, "deployment '" + name + "' was replaced or removed.");
    } catch (const std::exception& e) {
        return report_error(e);
    }
    if (status.is_null()) {
        return 130;
    }
    const std::string state = status.value("state", "");
    if (state == "serving") {
        std::cout << "Serving. Use model '" << alias << "' with this server." << std::endl;
        return 0;
    }
    if (state == "failed") {
        std::cerr << "Error: deployment failed: " << status.value("error", "") << std::endl;
    } else {
        std::cerr << "Error: deployment was stopped before it started serving." << std::endl;
    }
    return 1;
}

int ClusterCommands::status(const lemonade::LemonadeClient& client) const {
    const std::string not_found = "no deployment named '" + name_ + "'.";
    if (!valid_name(name_)) {
        std::cerr << "Error: " << not_found << std::endl;
        return 1;
    }
    json d;
    try {
        d = get_deployment(client, name_);
    } catch (const lemonade::HttpError& e) {
        return report_error(e, not_found);
    } catch (const std::exception& e) {
        return report_error(e);
    }
    if (json_output_) {
        std::cout << d.dump(2) << std::endl;
        return 0;
    }

    auto field = [](const std::string& label, const std::string& value) {
        std::cout << label << std::string(11 - label.size(), ' ') << value << std::endl;
    };
    field("Name:", d.value("name", ""));
    field("State:", d.value("state", ""));
    field("Model:", d.value("model", ""));
    field("Serves as:", d.value("alias", ""));
    field("Engine:", d.value("engine", ""));
    field("Backend:", or_dash(d.value("backend", "")));
    field("Head args:", or_dash(d.value("head_args", "")));
    if (d.contains("notes") && d["notes"].is_array()) {
        for (const auto& note : d["notes"]) {
            if (note.is_string()) field("Note:", note.get<std::string>());
        }
    }
    if (!d.value("error", "").empty()) {
        field("Error:", d.value("error", ""));
    }

    std::vector<std::vector<std::string>> rows;
    for (const auto& node : d["nodes"]) {
        rows.push_back({
            node.value("name", ""),
            node.value("local", false) ? "coordinator" : "worker",
            node.value("state", ""),
            or_dash(node.value("endpoint", "")),
            or_dash(node.value("error", "")),
        });
    }
    std::cout << std::endl;
    print_table({"NODE", "ROLE", "STATE", "ENDPOINT", "ERROR"}, rows);
    return 0;
}

int ClusterCommands::stop(const lemonade::LemonadeClient& client) const {
    const std::string not_found = "no deployment named '" + name_ + "'.";
    if (!valid_name(name_)) {
        std::cerr << "Error: " << not_found << std::endl;
        return 1;
    }
    json status;
    try {
        status = json::parse(client.make_request("/internal/cluster/deployments/" + name_, "DELETE"));
    } catch (const lemonade::HttpError& e) {
        return report_error(e, not_found);
    } catch (const std::exception& e) {
        return report_error(e);
    }
    std::cout << "Stopping " << name_ << std::endl;
    if (no_wait_) {
        return 0;
    }

    try {
        status = follow(client, name_, status, {"stopped", "failed"}, false);
    } catch (const lemonade::HttpError& e) {
        return report_error(e, "deployment '" + name_ + "' was replaced or removed.");
    } catch (const std::exception& e) {
        return report_error(e);
    }
    if (status.is_null()) {
        return 130;
    }
    if (status.value("state", "") == "failed") {
        std::cout << "It had already failed: " << status.value("error", "") << std::endl;
    } else {
        std::cout << "Stopped." << std::endl;
    }
    for (const auto& node : status["nodes"]) {
        if (node.value("state", "") == "cleanup_pending") {
            std::cout << "Node " << node.value("name", "")
                      << " did not confirm; it stops its RPC server once it loses the coordinator."
                      << std::endl;
        }
    }
    return 0;
}

} // namespace lemon_cli
