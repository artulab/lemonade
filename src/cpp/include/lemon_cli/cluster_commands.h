#pragma once

#include <string>
#include <vector>

namespace CLI { class App; }

namespace lemonade {
class LemonadeClient;
}

namespace lemon_cli {

class ClusterCommands {
public:
    explicit ClusterCommands(CLI::App& app);
    ClusterCommands(const ClusterCommands&) = delete;
    ClusterCommands& operator=(const ClusterCommands&) = delete;

    bool selected() const;
    int run(const lemonade::LemonadeClient& client, const std::string& host, int port,
            bool is_ssl) const;

private:
    int token_create(const lemonade::LemonadeClient& client, const std::string& host, int port,
                     bool is_ssl) const;
    int token_revoke(const lemonade::LemonadeClient& client) const;
    int nodes(const lemonade::LemonadeClient& client) const;
    int deploy(const lemonade::LemonadeClient& client) const;
    int status(const lemonade::LemonadeClient& client) const;
    int stop(const lemonade::LemonadeClient& client) const;

    CLI::App* cluster_cmd_ = nullptr;
    CLI::App* token_cmd_ = nullptr;
    CLI::App* token_create_cmd_ = nullptr;
    CLI::App* token_revoke_cmd_ = nullptr;
    CLI::App* nodes_cmd_ = nullptr;
    CLI::App* deploy_cmd_ = nullptr;
    CLI::App* status_cmd_ = nullptr;
    CLI::App* stop_cmd_ = nullptr;

    long long ttl_seconds_ = 0;
    bool json_output_ = false;
    std::string token_;
    std::string model_;
    std::vector<std::string> nodes_;
    int ctx_size_ = 0;
    std::string name_;
    std::string llamacpp_backend_;
    std::string llamacpp_args_;
    bool no_rpc_cache_ = false;
    bool no_wait_ = false;
};

} // namespace lemon_cli
