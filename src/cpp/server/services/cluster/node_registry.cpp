#include "lemon/cluster/node_registry.h"

#include <algorithm>
#include <cstdint>
#include <random>
#include <stdexcept>
#include <utility>

namespace lemon {
namespace cluster {

namespace {

// std::random_device reads the OS cryptographic source on Linux, Windows and
// macOS; a seeded std::mt19937 would make tokens predictable.
std::string random_hex(size_t num_bytes) {
    static const char* digits = "0123456789abcdef";
    std::random_device rd;
    std::string out;
    out.reserve(num_bytes * 2);
    uint32_t word = 0;
    for (size_t i = 0; i < num_bytes; ++i) {
        if (i % 4 == 0) word = rd();
        const uint8_t byte = static_cast<uint8_t>(word >> ((i % 4) * 8));
        out.push_back(digits[byte >> 4]);
        out.push_back(digits[byte & 0x0f]);
    }
    return out;
}

bool constant_time_equals(const std::string& a, const std::string& b) {
    if (a.size() != b.size()) return false;
    unsigned char diff = 0;
    for (size_t i = 0; i < a.size(); ++i) {
        diff |= static_cast<unsigned char>(a[i] ^ b[i]);
    }
    return diff == 0;
}

// Names appear in comma-separated node lists, so they are kept to a safe set.
bool valid_node_name(const std::string& name) {
    if (name.empty() || name.size() > 64) return false;
    return std::all_of(name.begin(), name.end(), [](unsigned char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
               c == '.' || c == '_' || c == '-';
    });
}

constexpr size_t kTokenBytes = 32;
constexpr const char* kLocalNodeId = "local";

} // namespace

const char* to_string(NodeState state) {
    return state == NodeState::Online ? "online" : "offline";
}

NodeRegistry::NodeRegistry(NodeRegistryOptions options) : options_(std::move(options)) {
    if (!options_.clock) {
        options_.clock = [] { return Clock::now(); };
    }
    Node local;
    local.info.id = kLocalNodeId;
    local.info.name = options_.local_name;
    local.info.address = options_.local_address;
    local.info.lemonade_version = options_.lemonade_version;
    local.info.last_seen = now();
    local.info.status = json::object();
    local.info.local = true;
    nodes_.emplace(kLocalNodeId, std::move(local));
}

NodeRegistry::~NodeRegistry() {
    shutdown();
}

NodeRegistry::Clock::time_point NodeRegistry::now() const {
    return options_.clock();
}

std::string NodeRegistry::create_join_token(std::chrono::seconds ttl) {
    if (ttl.count() < 0) {
        throw std::invalid_argument("join token TTL must not be negative");
    }
    std::lock_guard<std::mutex> lock(mutex_);
    std::string token = random_hex(kTokenBytes);
    join_tokens_[token] = ttl.count() == 0 ? std::nullopt
                                           : std::optional<Clock::time_point>(now() + ttl);
    return token;
}

bool NodeRegistry::revoke_join_token(const std::string& join_token) {
    std::lock_guard<std::mutex> lock(mutex_);
    for (auto it = join_tokens_.begin(); it != join_tokens_.end(); ++it) {
        if (constant_time_equals(it->first, join_token)) {
            join_tokens_.erase(it);
            return true;
        }
    }
    return false;
}

EnrollResult NodeRegistry::enroll(const std::string& join_token, const std::string& name,
                                  const std::string& lemonade_version,
                                  const std::string& observed_address) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto current = now();
    EnrollResult result;

    // Compare against every live token so the time taken does not depend on
    // which one matches.
    bool token_ok = false;
    for (const auto& [token, expires] : join_tokens_) {
        if (constant_time_equals(token, join_token) && (!expires || current < *expires)) {
            token_ok = true;
        }
    }
    if (!token_ok) {
        result.error = EnrollError::InvalidToken;
        result.message = "join token is invalid, revoked or expired";
        return result;
    }
    if (lemonade_version != options_.lemonade_version) {
        result.error = EnrollError::VersionMismatch;
        result.message = "node runs Lemonade " + lemonade_version + " but the coordinator runs " +
                         options_.lemonade_version;
        return result;
    }
    if (!valid_node_name(name)) {
        result.error = EnrollError::InvalidName;
        result.message = "node name must be 1-64 characters from A-Z, a-z, 0-9, '.', '_' and '-'";
        return result;
    }

    for (auto it = nodes_.begin(); it != nodes_.end(); ++it) {
        if (it->second.info.name != name) continue;
        if (it->second.info.local || it->second.info.state == NodeState::Online) {
            result.error = EnrollError::NameTaken;
            result.message = "node name '" + name + "' is already in use by an online node";
            return result;
        }
        drop_node_operations_locked(it->first);
        nodes_.erase(it);
        break;
    }

    std::string node_id;
    do {
        node_id = "node-" + random_hex(4);
    } while (nodes_.count(node_id));

    Node node;
    node.info.id = node_id;
    node.info.name = name;
    node.info.address = observed_address;
    node.info.lemonade_version = lemonade_version;
    node.info.last_seen = current;
    node.info.status = json::object();
    node.token = random_hex(kTokenBytes);

    result.node_id = node_id;
    result.node_token = node.token;
    nodes_.emplace(node_id, std::move(node));
    return result;
}

bool NodeRegistry::authenticate(const std::string& node_id, const std::string& node_token) const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = nodes_.find(node_id);
    if (it == nodes_.end() || it->second.info.local || it->second.token.empty()) {
        return false;
    }
    return constant_time_equals(it->second.token, node_token);
}

bool NodeRegistry::heartbeat(const std::string& node_id, const json& status,
                             const std::vector<OperationResult>& results) {
    std::lock_guard<std::mutex> lock(mutex_);
    Node* node = find_node_locked(node_id);
    if (!node || node->info.local) {
        return false;
    }
    const auto current = now();
    node->info.last_seen = current;
    node->info.state = NodeState::Online;
    if (!status.is_null()) {
        node->info.status = status;
    }
    bool delivered = false;
    for (const auto& r : results) {
        auto it = pending_.find(r.id);
        if (it == pending_.end() || it->second.node_id != node_id || it->second.result) {
            continue;
        }
        it->second.result = r;
        it->second.updated = current;
        delivered = true;
    }
    if (delivered) {
        changed_.notify_all();
    }
    return true;
}

std::string NodeRegistry::enqueue(const std::string& node_id, const std::string& type,
                                  const json& args) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (shut_down_) {
        throw std::runtime_error("node registry is shut down");
    }
    Node* node = find_node_locked(node_id);
    if (!node) {
        throw std::invalid_argument("unknown node '" + node_id + "'");
    }
    if (node->info.local) {
        throw std::invalid_argument("operations cannot be queued for the local node");
    }
    if (node->info.state != NodeState::Online) {
        throw std::runtime_error("node '" + node->info.name + "' is offline");
    }
    if (operations_for_node_locked(node_id) >= options_.max_operations_per_node) {
        throw std::runtime_error("too many operations are pending for node '" + node->info.name + "'");
    }

    Operation op;
    op.id = "op-" + std::to_string(next_operation_++);
    op.type = type;
    op.args = args;
    pending_[op.id] = PendingResult{node_id, std::nullopt, now()};
    node->queue.push_back(op);
    changed_.notify_all();
    return op.id;
}

std::vector<Operation> NodeRegistry::take_operations(const std::string& node_id,
                                                     std::chrono::milliseconds wait) {
    std::unique_lock<std::mutex> lock(mutex_);
    changed_.wait_for(lock, wait, [&] {
        Node* node = find_node_locked(node_id);
        return shut_down_ || !node || !node->queue.empty();
    });
    std::vector<Operation> taken;
    if (Node* node = find_node_locked(node_id)) {
        taken.swap(node->queue);
    }
    return taken;
}

std::optional<OperationResult> NodeRegistry::wait_result(const std::string& operation_id,
                                                         std::chrono::milliseconds timeout) {
    std::unique_lock<std::mutex> lock(mutex_);
    changed_.wait_for(lock, timeout, [&] {
        auto it = pending_.find(operation_id);
        return shut_down_ || it == pending_.end() || it->second.result.has_value();
    });
    auto it = pending_.find(operation_id);
    if (it == pending_.end()) {
        return std::nullopt;
    }
    std::optional<OperationResult> result = std::move(it->second.result);
    pending_.erase(it);
    return result;
}

std::vector<NodeInfo> NodeRegistry::list() const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<NodeInfo> out;
    out.reserve(nodes_.size());
    for (const auto& [id, node] : nodes_) {
        out.push_back(node.info);
    }
    std::sort(out.begin(), out.end(), [](const NodeInfo& a, const NodeInfo& b) {
        if (a.local != b.local) return a.local;
        return a.name < b.name;
    });
    return out;
}

void NodeRegistry::expire() {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto current = now();
    bool changed = false;

    for (auto& [id, node] : nodes_) {
        if (node.info.local || node.info.state != NodeState::Online) continue;
        if (current - node.info.last_seen > options_.lease) {
            node.info.state = NodeState::Offline;
            drop_node_operations_locked(id);
            changed = true;
        }
    }
    for (auto it = join_tokens_.begin(); it != join_tokens_.end();) {
        it = (it->second && current >= *it->second) ? join_tokens_.erase(it) : std::next(it);
    }
    for (auto it = pending_.begin(); it != pending_.end();) {
        const bool unclaimed = it->second.result && current - it->second.updated > options_.lease;
        it = unclaimed ? pending_.erase(it) : std::next(it);
    }
    if (changed) {
        changed_.notify_all();
    }
}

void NodeRegistry::shutdown() {
    std::lock_guard<std::mutex> lock(mutex_);
    shut_down_ = true;
    changed_.notify_all();
}

NodeRegistry::Node* NodeRegistry::find_node_locked(const std::string& node_id) {
    auto it = nodes_.find(node_id);
    return it == nodes_.end() ? nullptr : &it->second;
}

size_t NodeRegistry::operations_for_node_locked(const std::string& node_id) const {
    return static_cast<size_t>(std::count_if(pending_.begin(), pending_.end(), [&](const auto& entry) {
        return entry.second.node_id == node_id;
    }));
}

// Waiters on dropped operations wake and get no result.
void NodeRegistry::drop_node_operations_locked(const std::string& node_id) {
    if (Node* node = find_node_locked(node_id)) {
        node->queue.clear();
    }
    for (auto it = pending_.begin(); it != pending_.end();) {
        it = (it->second.node_id == node_id) ? pending_.erase(it) : std::next(it);
    }
    changed_.notify_all();
}

} // namespace cluster
} // namespace lemon
