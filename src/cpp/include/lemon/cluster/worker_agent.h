#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <vector>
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
// polls in a loop, running each operation it receives and reporting the result
// with the next poll. Retries with backoff while the coordinator is unreachable
// and re-enrolls when the coordinator no longer knows this node.
class WorkerAgent {
public:
    // An empty transport uses utils::HttpClient.
    explicit WorkerAgent(WorkerAgentOptions options, Transport transport = {});
    ~WorkerAgent();

    WorkerAgent(const WorkerAgent&) = delete;
    WorkerAgent& operator=(const WorkerAgent&) = delete;

    // Handlers and the status provider must be set before start().
    void register_handler(const std::string& type, OperationHandler handler);
    void set_status_provider(std::function<json()> provider);

    void start();

    // Aborts a poll in flight and joins the thread. Safe to call repeatedly.
    void stop();

    // Empty until enrolled, and again after the coordinator rejects this node.
    std::string node_id() const;

private:
    void run();
    bool enroll();
    bool poll();
    void run_operations(const json& operations);
    void wait_backoff();
    void reset_backoff();
    void log_problem(const std::string& message, bool error = false);
    std::string url(const std::string& path) const;

    WorkerAgentOptions options_;
    Transport transport_;
    std::map<std::string, OperationHandler> handlers_;
    std::function<json()> status_provider_;

    std::thread thread_;
    std::atomic<bool> stopping_{false};
    std::mutex wait_mutex_;
    std::condition_variable wait_cv_;

    // Owned by the agent thread, except node_id_, which node_id() reads.
    mutable std::mutex state_mutex_;
    std::string node_id_;
    std::string node_token_;
    long poll_seconds_ = 0;
    json pending_results_ = json::array();
    std::chrono::milliseconds backoff_{0};
    std::string last_problem_;
};

} // namespace cluster
} // namespace lemon
