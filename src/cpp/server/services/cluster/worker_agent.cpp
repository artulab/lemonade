#include "lemon/cluster/worker_agent.h"

#include <algorithm>
#include <exception>
#include <utility>
#include "lemon/utils/aixlog.hpp"
#include "lemon/utils/http_client.h"

namespace lemon {
namespace cluster {

namespace {

constexpr long kEnrollTimeoutSeconds = 30;
// A poll may legitimately wait poll_seconds; allow for the round trip on top.
constexpr long kPollTimeoutMarginSeconds = 10;

TransportReply http_transport(const std::string& url, const std::string& body,
                              const std::map<std::string, std::string>& headers,
                              long timeout_seconds, const utils::CancelToken& cancel) {
    // The coordinator URL comes from --controller, and plain http is allowed there.
    utils::HttpResponse response = utils::HttpClient::post(
        url, body, headers, timeout_seconds, utils::HttpSecurityPolicy::AllowInsecureHttp, cancel);
    return {response.status_code, response.body};
}

std::string error_code(const std::string& body) {
    json parsed = json::parse(body, nullptr, false);
    if (parsed.is_object() && parsed.contains("error") && parsed["error"].is_object()) {
        return parsed["error"].value("code", "");
    }
    return "";
}

std::string error_message(const TransportReply& reply) {
    json parsed = json::parse(reply.body, nullptr, false);
    if (parsed.is_object() && parsed.contains("error") && parsed["error"].is_object()) {
        return parsed["error"].value("message", "");
    }
    return "HTTP " + std::to_string(reply.status);
}

} // namespace

WorkerAgent::WorkerAgent(WorkerAgentOptions options, Transport transport)
    : options_(std::move(options)), transport_(std::move(transport)) {
    if (!transport_) {
        transport_ = http_transport;
    }
    while (!options_.controller_url.empty() && options_.controller_url.back() == '/') {
        options_.controller_url.pop_back();
    }
}

WorkerAgent::~WorkerAgent() {
    stop();
}

void WorkerAgent::register_handler(const std::string& type, OperationHandler handler) {
    handlers_[type] = std::move(handler);
}

void WorkerAgent::set_status_provider(std::function<json()> provider) {
    status_provider_ = std::move(provider);
}

void WorkerAgent::set_on_coordinator_lost(std::function<void(const std::string& reason)> callback) {
    on_coordinator_lost_ = std::move(callback);
}

void WorkerAgent::start() {
    if (thread_.joinable()) {
        return;
    }
    if (options_.controller_url.rfind("http://", 0) == 0) {
        LOG(WARNING, "Cluster") << "The coordinator URL uses plain HTTP, so the join token and node "
                                << "token travel unencrypted; use it only on a trusted network"
                                << std::endl;
    }
    stopping_ = false;
    executor_ = std::thread(&WorkerAgent::run_operations, this);
    thread_ = std::thread(&WorkerAgent::run, this);
}

void WorkerAgent::stop() {
    {
        std::lock_guard<std::mutex> lock(wait_mutex_);
        stopping_ = true;
    }
    wait_cv_.notify_all();
    {
        std::lock_guard<std::mutex> lock(ops_mutex_);
    }
    ops_cv_.notify_all();
    if (thread_.joinable()) {
        thread_.join();
    }
    if (executor_.joinable()) {
        executor_.join();
    }
}

std::string WorkerAgent::node_id() const {
    std::lock_guard<std::mutex> lock(state_mutex_);
    return node_id_;
}

std::string WorkerAgent::url(const std::string& path) const {
    return options_.controller_url + path;
}

void WorkerAgent::run() {
    while (!stopping_) {
        check_lease();
        const bool enrolled = !node_id().empty();
        const bool ok = enrolled ? poll() : enroll();
        if (stopping_) {
            break;
        }
        if (!ok) {
            check_lease();
            wait_backoff();
        }
    }
}

void WorkerAgent::run_operations() {
    while (true) {
        json op;
        {
            std::unique_lock<std::mutex> lock(ops_mutex_);
            ops_cv_.wait(lock, [this] { return stopping_ || !queued_operations_.empty(); });
            if (stopping_) {
                return;
            }
            op = std::move(queued_operations_.front());
            queued_operations_.pop_front();
        }
        const std::string id = op.value("id", "");
        const std::string type = op.value("type", "");
        json result = {{"id", id}, {"ok", false}, {"data", nullptr}, {"error", ""}};
        auto handler = handlers_.find(type);
        if (handler == handlers_.end()) {
            result["error"] = "unknown operation type '" + type + "'";
        } else {
            try {
                result["data"] = handler->second(op.value("args", json::object()));
                result["ok"] = true;
            } catch (const std::exception& e) {
                result["error"] = e.what();
            }
        }
        if (!result["ok"].get<bool>()) {
            LOG(WARNING, "Cluster") << "Operation " << id << " (" << type
                                    << ") failed: " << result["error"].get<std::string>() << std::endl;
        }
        std::lock_guard<std::mutex> lock(ops_mutex_);
        pending_results_.push_back(std::move(result));
    }
}

bool WorkerAgent::enroll() {
    const json body = {{"token", options_.join_token},
                       {"name", options_.node_name},
                       {"lemonade_version", options_.lemonade_version}};
    utils::CancelToken cancel;
    cancel.flag = &stopping_;
    try {
        const TransportReply reply = transport_(url("/cluster/enroll"), body.dump(),
                                                {{"Content-Type", "application/json"}},
                                                kEnrollTimeoutSeconds, cancel);
        if (reply.status == 200) {
            const json parsed = json::parse(reply.body);
            {
                std::lock_guard<std::mutex> lock(state_mutex_);
                node_id_ = parsed.at("node_id").get<std::string>();
                node_token_ = parsed.at("node_token").get<std::string>();
                poll_seconds_ = parsed.at("poll_seconds").get<long>();
                lease_seconds_ = parsed.value("lease_seconds", 0L);
            }
            last_contact_ = Clock::now();
            lost_reported_ = false;
            reset_backoff();
            LOG(INFO, "Cluster") << "Enrolled with the coordinator at " << options_.controller_url
                                 << " as node '" << options_.node_name << "' (" << node_id() << ")"
                                 << std::endl;
            return true;
        }
        const std::string code = error_code(reply.body);
        if (reply.status == 401) {
            log_problem("The coordinator rejected the join token: it is unknown, revoked or expired, "
                        "or the coordinator restarted and a new token is needed",
                        true);
        } else if (code == "version_mismatch") {
            log_problem("Cannot join the cluster: " + error_message(reply), true);
        } else if (code == "name_taken") {
            log_problem("Node name '" + options_.node_name +
                        "' is still held by an online node; retrying until its lease runs out");
        } else {
            log_problem("Enrollment failed: " + error_message(reply), true);
        }
    } catch (const std::exception& e) {
        if (!stopping_) {
            log_problem("Cannot reach the coordinator at " + options_.controller_url + ": " + e.what());
        }
    }
    return false;
}

bool WorkerAgent::poll() {
    std::string node_id;
    std::string node_token;
    long poll_seconds = 0;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        node_id = node_id_;
        node_token = node_token_;
        poll_seconds = poll_seconds_;
    }
    json results;
    {
        std::lock_guard<std::mutex> lock(ops_mutex_);
        results = pending_results_;
    }
    const json body = {{"status", status_provider_ ? status_provider_() : json{{"processes", json::array()}}},
                       {"results", results}};
    utils::CancelToken cancel;
    cancel.flag = &stopping_;
    try {
        const TransportReply reply = transport_(
            url("/cluster/nodes/" + node_id + "/poll"), body.dump(),
            {{"Content-Type", "application/json"}, {"Authorization", "Bearer " + node_token}},
            poll_seconds + kPollTimeoutMarginSeconds, cancel);
        if (reply.status == 200) {
            const json operations = json::parse(reply.body).at("operations");
            last_contact_ = Clock::now();
            lost_reported_ = false;
            reset_backoff();
            std::lock_guard<std::mutex> lock(ops_mutex_);
            // Results that finished during this poll stay for the next one.
            pending_results_.erase(pending_results_.begin(),
                                   pending_results_.begin() +
                                       std::min(results.size(), pending_results_.size()));
            for (const auto& op : operations) {
                queued_operations_.push_back(op);
            }
            ops_cv_.notify_all();
            return true;
        }
        if (reply.status == 401) {
            LOG(WARNING, "Cluster") << "The coordinator no longer knows this node; enrolling again"
                                    << std::endl;
            lose_identity("the coordinator no longer knows this node");
            return true;
        }
        log_problem("Poll failed: " + error_message(reply), true);
    } catch (const std::exception& e) {
        if (!stopping_) {
            log_problem("Lost contact with the coordinator at " + options_.controller_url + ": " +
                        e.what());
        }
    }
    return false;
}

// The coordinator dropped this node's work along with its identity.
void WorkerAgent::lose_identity(const std::string& reason) {
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        node_id_.clear();
        node_token_.clear();
    }
    {
        std::lock_guard<std::mutex> lock(ops_mutex_);
        queued_operations_.clear();
        pending_results_ = json::array();
    }
    if (on_coordinator_lost_) {
        on_coordinator_lost_(reason);
    }
}

void WorkerAgent::check_lease() {
    if (lost_reported_ || lease_seconds_ <= 0 || node_id().empty()) {
        return;
    }
    if (Clock::now() - last_contact_ > std::chrono::seconds(lease_seconds_)) {
        lost_reported_ = true;
        LOG(WARNING, "Cluster") << "No contact with the coordinator for " << lease_seconds_
                                << " s; it has marked this node offline" << std::endl;
        if (on_coordinator_lost_) {
            on_coordinator_lost_("no contact with the coordinator for " +
                                 std::to_string(lease_seconds_) + " s");
        }
    }
}

void WorkerAgent::wait_backoff() {
    backoff_ = backoff_.count() == 0 ? options_.initial_backoff
                                     : std::min(backoff_ * 2, options_.max_backoff);
    std::unique_lock<std::mutex> lock(wait_mutex_);
    wait_cv_.wait_for(lock, backoff_, [this] { return stopping_.load(); });
}

void WorkerAgent::reset_backoff() {
    backoff_ = std::chrono::milliseconds(0);
    if (!last_problem_.empty()) {
        LOG(INFO, "Cluster") << "Connected to the coordinator again" << std::endl;
        last_problem_.clear();
    }
}

// Repeats of the same problem during retries go to the debug log only.
void WorkerAgent::log_problem(const std::string& message, bool error) {
    if (message == last_problem_) {
        LOG(DEBUG, "Cluster") << message << std::endl;
        return;
    }
    last_problem_ = message;
    if (error) {
        LOG(ERROR, "Cluster") << message << std::endl;
    } else {
        LOG(WARNING, "Cluster") << message << std::endl;
    }
}

} // namespace cluster
} // namespace lemon
