#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <vector>
#include <nlohmann/json.hpp>
#include "lemon/cluster/cluster_settings.h"

namespace lemon {

using json = nlohmann::json;

namespace cluster {

enum class NodeState { Online, Offline };

const char* to_string(NodeState state);

struct NodeInfo {
    std::string id;
    std::string name;
    std::string address;
    NodeState state = NodeState::Online;
    std::string lemonade_version;
    std::chrono::steady_clock::time_point last_seen;
    json status;  // Reported by the node; not interpreted here
    bool local = false;
};

struct Operation {
    std::string id;
    std::string type;
    json args;
};

struct OperationResult {
    std::string id;
    bool ok = false;
    json data;
    std::string error;
};

enum class EnrollError { None, InvalidToken, VersionMismatch, NameTaken, InvalidName };

struct EnrollResult {
    EnrollError error = EnrollError::None;
    std::string message;
    std::string node_id;
    std::string node_token;
};

struct NodeRegistryOptions {
    std::string local_name;
    std::string local_address;
    std::string lemonade_version;  // Enrolling nodes must report exactly this
    std::chrono::seconds poll_wait{kDefaultPollSeconds};
    std::chrono::seconds lease{kDefaultLeaseSeconds};
    size_t max_operations_per_node = 64;
    std::function<std::chrono::steady_clock::time_point()> clock;  // Defaults to steady_clock::now
};

// The coordinator's in-memory view of the cluster: join tokens, enrolled
// nodes, their last heartbeat and status, and the operations queued for them.
// The coordinator itself is a local node that is always online.
class NodeRegistry {
public:
    using Clock = std::chrono::steady_clock;

    explicit NodeRegistry(NodeRegistryOptions options);
    ~NodeRegistry();

    NodeRegistry(const NodeRegistry&) = delete;
    NodeRegistry& operator=(const NodeRegistry&) = delete;

    // Join tokens may be used by any number of nodes. A TTL of 0 means the
    // token never expires; it stays valid until revoked. Throws
    // std::invalid_argument for a negative TTL.
    std::string create_join_token(std::chrono::seconds ttl = std::chrono::seconds{0});

    // Stops new enrollments with the token. Nodes that already enrolled keep
    // working. Returns false for an unknown token.
    bool revoke_join_token(const std::string& join_token);

    // A name held by an online node is refused; a name held by an offline
    // node is taken over, which drops the old entry and its queued operations.
    EnrollResult enroll(const std::string& join_token, const std::string& name,
                        const std::string& lemonade_version, const std::string& observed_address);

    bool authenticate(const std::string& node_id, const std::string& node_token) const;

    // Records a poll from the node. Results are kept only for operations
    // queued for that node and still awaited. Returns false for an unknown node.
    bool heartbeat(const std::string& node_id, const json& status,
                   const std::vector<OperationResult>& results);

    // Returns the operation id. Throws std::invalid_argument for an unknown or
    // local node and std::runtime_error when the node is offline, its queue
    // is full, or the registry is shut down.
    std::string enqueue(const std::string& node_id, const std::string& type, const json& args);

    // Waits until operations are queued for the node, the wait ends, or the
    // registry shuts down. Returned operations are not delivered again.
    std::vector<Operation> take_operations(const std::string& node_id, std::chrono::milliseconds wait);

    // Waits for the result of one operation. On timeout the operation is
    // abandoned and a late result is dropped, unless abandon_on_timeout is
    // false, which lets a caller wait in slices.
    std::optional<OperationResult> wait_result(const std::string& operation_id,
                                               std::chrono::milliseconds timeout,
                                               bool abandon_on_timeout = true);

    // False once the operation's result was taken, it was abandoned, or its
    // node went offline or was replaced.
    bool operation_pending(const std::string& operation_id) const;

    std::vector<NodeInfo> list() const;

    // Marks nodes silent for longer than the lease offline, and drops
    // expired TTL tokens and results nobody waited for.
    void expire();

    // Wakes every waiting call; later waits return immediately.
    void shutdown();

    std::chrono::seconds poll_wait() const { return options_.poll_wait; }
    std::chrono::seconds lease() const { return options_.lease; }

private:
    struct Node {
        NodeInfo info;
        std::string token;
        std::vector<Operation> queue;
    };
    struct PendingResult {
        std::string node_id;
        std::optional<OperationResult> result;
        Clock::time_point updated;
    };

    Clock::time_point now() const;
    Node* find_node_locked(const std::string& node_id);
    size_t operations_for_node_locked(const std::string& node_id) const;
    void drop_node_operations_locked(const std::string& node_id);

    NodeRegistryOptions options_;
    mutable std::mutex mutex_;
    std::condition_variable changed_;
    std::map<std::string, std::optional<Clock::time_point>> join_tokens_;  // Token -> expiry, if any
    std::map<std::string, Node> nodes_;
    std::map<std::string, PendingResult> pending_;  // Keyed by operation id
    unsigned long long next_operation_ = 1;
    bool shut_down_ = false;
};

} // namespace cluster
} // namespace lemon
