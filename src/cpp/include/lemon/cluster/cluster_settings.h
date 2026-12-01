#pragma once

#include <algorithm>
#include <string>
#include <vector>

namespace lemon {
namespace cluster {

enum class ClusterRole { Standalone, Coordinator, Worker };

constexpr int kDefaultPollSeconds = 20;
constexpr int kDefaultLeaseSeconds = 60;

struct ClusterSettings {
    ClusterRole role = ClusterRole::Standalone;
    std::string node_name;       // Empty = derive from the hostname
    std::string controller_url;  // Worker only: coordinator base URL
    std::string join_token;      // Worker only
    int poll_seconds = 0;        // Coordinator only; 0 = default. Hidden, for tests
    int lease_seconds = 0;       // Coordinator only; 0 = default. Hidden, for tests
};

inline const char* to_string(ClusterRole role) {
    switch (role) {
        case ClusterRole::Coordinator: return "coordinator";
        case ClusterRole::Worker: return "worker";
        case ClusterRole::Standalone: break;
    }
    return "standalone";
}

// Node names appear in comma-separated node lists, so they are kept to a safe set.
inline bool is_valid_node_name(const std::string& name) {
    if (name.empty() || name.size() > 64) return false;
    return std::all_of(name.begin(), name.end(), [](unsigned char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
               c == '.' || c == '_' || c == '-';
    });
}

constexpr const char* kNodeNameRule = "1-64 characters from A-Z, a-z, 0-9, '.', '_' and '-'";

// Returns an empty string when the settings are valid, otherwise a message
// naming every offending flag.
inline std::string validate_cluster_settings(const ClusterSettings& s) {
    std::vector<std::string> problems;

    switch (s.role) {
        case ClusterRole::Standalone:
            if (!s.node_name.empty()) problems.push_back("--name requires --role coordinator or worker");
            if (!s.controller_url.empty()) problems.push_back("--controller requires --role worker");
            if (!s.join_token.empty()) problems.push_back("--join-token requires --role worker");
            break;
        case ClusterRole::Coordinator:
            if (!s.controller_url.empty()) problems.push_back("--controller is only valid with --role worker");
            if (!s.join_token.empty()) problems.push_back("--join-token is only valid with --role worker");
            break;
        case ClusterRole::Worker: {
            if (s.controller_url.empty()) {
                problems.push_back("--role worker requires --controller");
            } else if (s.controller_url.rfind("http://", 0) != 0 &&
                       s.controller_url.rfind("https://", 0) != 0) {
                problems.push_back("--controller must start with http:// or https://");
            }
            if (s.join_token.empty()) {
                problems.push_back("--role worker requires --join-token or LEMONADE_CLUSTER_JOIN_TOKEN");
            }
            break;
        }
    }
    if (s.poll_seconds != 0 || s.lease_seconds != 0) {
        if (s.role != ClusterRole::Coordinator) {
            problems.push_back("--cluster-poll-seconds and --cluster-lease-seconds require --role coordinator");
        } else if (s.poll_seconds < 0 || s.lease_seconds < 0) {
            problems.push_back("--cluster-poll-seconds and --cluster-lease-seconds must not be negative");
        } else {
            const int poll = s.poll_seconds > 0 ? s.poll_seconds : kDefaultPollSeconds;
            const int lease = s.lease_seconds > 0 ? s.lease_seconds : kDefaultLeaseSeconds;
            if (lease <= poll) {
                problems.push_back("the cluster lease (" + std::to_string(lease) +
                                   " s) must be longer than the poll wait (" + std::to_string(poll) + " s)");
            }
        }
    }
    if (s.role != ClusterRole::Standalone && !s.node_name.empty() && !is_valid_node_name(s.node_name)) {
        problems.push_back(std::string("--name must be ") + kNodeNameRule);
    }

    std::string message;
    for (const auto& p : problems) {
        if (!message.empty()) message += "; ";
        message += p;
    }
    return message;
}

} // namespace cluster
} // namespace lemon
