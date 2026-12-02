#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <functional>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <nlohmann/json.hpp>
#include <lemon/utils/cancel_token.h>

namespace lemon {

using json = nlohmann::json;

namespace cluster {

struct WorkerAgentOptions {
    std::string controller_url;
    std::string join_token;
    std::string node_name;
    std::string lemonade_version;
    std::chrono::milliseconds initial_backoff{1000};
    std::chrono::milliseconds max_backoff{30000};
};

struct TransportReply {
    int status = 0;
    std::string body;
};

// Sends one JSON POST and returns the HTTP status and body. Throws when the
// coordinator cannot be reached or `cancel` fires. Replaced in tests.
using Transport = std::function<TransportReply(const std::string& url, const std::string& body,
                                               const std::map<std::string, std::string>& headers,
                                               long timeout_seconds, const utils::CancelToken& cancel)>;

// Returns the operation's result data; throws to report a failure.
using OperationHandler = std::function<json(const json& args)>;

// Runs on a worker: enrolls with the coordinator using the join token, then
// polls in a loop. Operations it receives run one at a time on a separate
// thread, so polling, and with it the node's lease, continues during a long
// operation; each result goes out with the first poll after it finishes.
// Retries with backoff while the coordinator is unreachable and re-enrolls
// when the coordinator no longer knows this node.
class WorkerAgent {
public:
    // An empty transport uses utils::HttpClient.
    explicit WorkerAgent(WorkerAgentOptions options, Transport transport = {});
    ~WorkerAgent();

    WorkerAgent(const WorkerAgent&) = delete;
    WorkerAgent& operator=(const WorkerAgent&) = delete;

    // Handlers and callbacks must be set before start().
    void register_handler(const std::string& type, OperationHandler handler);
    void set_status_provider(std::function<json()> provider);
    // Called when no poll has succeeded for the lease, or when the coordinator
    // no longer knows this node. Either way the coordinator has dropped this
    // node's work, so whatever it started must stop.
    void set_on_coordinator_lost(std::function<void(const std::string& reason)> callback);

    void start();

    // Aborts a poll in flight and joins both threads. A running operation is
    // waited for, so its owner must cancel it first. Safe to call repeatedly.
    void stop();

    // Empty until enrolled, and again after the coordinator rejects this node.
    std::string node_id() const;

private:
    using Clock = std::chrono::steady_clock;

    void run();
    void run_operations();
    bool enroll();
    bool poll();
    void lose_identity(const std::string& reason);
    void check_lease();
    void wait_backoff();
    void reset_backoff();
    void log_problem(const std::string& message, bool error = false);
    std::string url(const std::string& path) const;

    WorkerAgentOptions options_;
    Transport transport_;
    std::map<std::string, OperationHandler> handlers_;
    std::function<json()> status_provider_;
    std::function<void(const std::string&)> on_coordinator_lost_;

    std::thread thread_;
    std::thread executor_;
    std::atomic<bool> stopping_{false};
    std::mutex wait_mutex_;
    std::condition_variable wait_cv_;

    // Shared between the poll thread and the executor.
    std::mutex ops_mutex_;
    std::condition_variable ops_cv_;
    std::deque<json> queued_operations_;
    json pending_results_ = json::array();

    // Owned by the poll thread, except node_id_, which node_id() reads.
    mutable std::mutex state_mutex_;
    std::string node_id_;
    std::string node_token_;
    long poll_seconds_ = 0;
    long lease_seconds_ = 0;
    Clock::time_point last_contact_;
    bool lost_reported_ = false;
    std::chrono::milliseconds backoff_{0};
    std::string last_problem_;
};

} // namespace cluster
} // namespace lemon
