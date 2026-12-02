#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <functional>
#include <map>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
#include <lemon/cluster/worker_agent.h>

using namespace std::chrono_literals;
using lemon::json;
using lemon::cluster::TransportReply;
using lemon::cluster::WorkerAgent;
using lemon::cluster::WorkerAgentOptions;
using lemon::utils::CancelToken;
using Clock = std::chrono::steady_clock;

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

struct Call {
    std::string url;
    json body;
    std::map<std::string, std::string> headers;
    long timeout_seconds = 0;
};

// Records every request the agent sends and answers through `respond`.
class FakeCoordinator {
public:
    std::function<TransportReply(const Call&, int index, const CancelToken&)> respond;

    lemon::cluster::Transport transport() {
        return [this](const std::string& url, const std::string& body,
                      const std::map<std::string, std::string>& headers, long timeout,
                      const CancelToken& cancel) {
            Call call{url, json::parse(body), headers, timeout};
            int index = 0;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                calls_.push_back(call);
                index = static_cast<int>(count_locked(path_of(url)));
            }
            changed_.notify_all();
            return respond(call, index, cancel);
        };
    }

    // Number of requests whose URL contains `fragment`.
    size_t count(const std::string& fragment) {
        std::lock_guard<std::mutex> lock(mutex_);
        return count_locked(fragment);
    }

    std::vector<Call> calls(const std::string& fragment) {
        std::lock_guard<std::mutex> lock(mutex_);
        std::vector<Call> out;
        for (const auto& c : calls_) {
            if (c.url.find(fragment) != std::string::npos) out.push_back(c);
        }
        return out;
    }

    bool wait_until(const std::function<bool()>& done, std::chrono::milliseconds timeout = 5000ms) {
        const auto deadline = Clock::now() + timeout;
        while (Clock::now() < deadline) {
            if (done()) return true;
            std::unique_lock<std::mutex> lock(mutex_);
            changed_.wait_for(lock, 10ms);
        }
        return done();
    }

private:
    static std::string path_of(const std::string& url) {
        return url.find("/enroll") != std::string::npos ? "/enroll" : "/poll";
    }
    size_t count_locked(const std::string& fragment) const {
        size_t n = 0;
        for (const auto& c : calls_) {
            if (c.url.find(fragment) != std::string::npos) ++n;
        }
        return n;
    }

    std::mutex mutex_;
    std::condition_variable changed_;
    std::vector<Call> calls_;
};

static WorkerAgentOptions options() {
    WorkerAgentOptions o;
    o.controller_url = "http://coordinator.test:13305/";
    o.join_token = "join-token";
    o.node_name = "node-b";
    o.lemonade_version = "1.2.3";
    o.initial_backoff = 10ms;
    o.max_backoff = 40ms;
    return o;
}

static TransportReply enrolled(const std::string& id, const std::string& token) {
    return {200, json{{"node_id", id}, {"node_token", token}, {"poll_seconds", 1}, {"lease_seconds", 3}}.dump()};
}

static TransportReply operations(const json& ops = json::array()) {
    // A real poll waits; pause briefly so the agent does not spin.
    std::this_thread::sleep_for(5ms);
    return {200, json{{"operations", ops}}.dump()};
}

static TransportReply error_reply(int status, const std::string& code) {
    return {status, json{{"error", {{"code", code}, {"message", code}}}}.dump()};
}

static void test_enrolls_then_polls() {
    FakeCoordinator fake;
    fake.respond = [](const Call& c, int, const CancelToken&) {
        return c.url.find("/enroll") != std::string::npos ? enrolled("node-1", "secret-1") : operations();
    };
    WorkerAgent agent(options(), fake.transport());
    agent.start();
    const bool polled = fake.wait_until([&] { return fake.count("/poll") >= 2; });
    agent.stop();

    check(polled, "agent polls after enrolling");
    auto enrolls = fake.calls("/enroll");
    check(!enrolls.empty() && enrolls[0].url == "http://coordinator.test:13305/cluster/enroll",
          "enrolls at the controller URL without a doubled slash");
    check(!enrolls.empty() && enrolls[0].body["token"] == "join-token" &&
              enrolls[0].body["name"] == "node-b" && enrolls[0].body["lemonade_version"] == "1.2.3",
          "enrollment sends token, name and version");
    auto polls = fake.calls("/poll");
    check(!polls.empty() && polls[0].url == "http://coordinator.test:13305/cluster/nodes/node-1/poll",
          "polls its own node URL");
    check(!polls.empty() && polls[0].headers["Authorization"] == "Bearer secret-1",
          "poll carries the node token");
    check(!polls.empty() && polls[0].timeout_seconds > 1, "poll timeout exceeds the poll wait");
    check(!polls.empty() && polls[0].body["status"] == json{{"processes", json::array()}},
          "default status is an empty process list");
    check(agent.node_id() == "node-1", "node_id() reports the enrolled id");
}

static void test_runs_operations_and_reports_results() {
    FakeCoordinator fake;
    fake.respond = [](const Call& c, int index, const CancelToken&) {
        if (c.url.find("/enroll") != std::string::npos) return enrolled("node-1", "secret-1");
        if (index == 1) {
            return operations({{{"id", "op-1"}, {"type", "echo"}, {"args", {{"x", 1}}}},
                               {{"id", "op-2"}, {"type", "boom"}, {"args", json::object()}},
                               {{"id", "op-3"}, {"type", "nope"}, {"args", json::object()}}});
        }
        return operations();
    };
    WorkerAgent agent(options(), fake.transport());
    agent.register_handler("echo", [](const json& args) { return args; });
    agent.register_handler("boom", [](const json&) -> json { throw std::runtime_error("bad thing"); });
    agent.start();
    fake.wait_until([&] {
        size_t n = 0;
        for (const auto& p : fake.calls("/poll")) n += p.body["results"].size();
        return n >= 3;
    });
    fake.wait_until([&] { return false; }, 100ms);  // a few more polls must not resend
    agent.stop();

    // Operations run in the background, so their results may span several polls.
    std::map<std::string, json> results;
    int deliveries = 0;
    for (const auto& p : fake.calls("/poll")) {
        for (const auto& r : p.body["results"]) {
            results[r["id"].get<std::string>()] = r;
            ++deliveries;
        }
    }
    check(results.size() == 3, "results of all three operations arrive");
    check(deliveries == 3, "each result is sent once");
    if (results.size() == 3) {
        check(results["op-1"]["ok"] == true && results["op-1"]["data"]["x"] == 1,
              "a handler's return value becomes the result data");
        check(results["op-2"]["ok"] == false && results["op-2"]["error"] == "bad thing",
              "a handler's exception becomes the result error");
        check(results["op-3"]["ok"] == false &&
                  results["op-3"]["error"].get<std::string>().find("unknown operation type") != std::string::npos,
              "an unknown operation type is an error result");
    }
}

static void test_results_survive_a_failed_poll() {
    FakeCoordinator fake;
    fake.respond = [](const Call& c, int index, const CancelToken&) -> TransportReply {
        if (c.url.find("/enroll") != std::string::npos) return enrolled("node-1", "secret-1");
        if (index == 1) return operations({{{"id", "op-1"}, {"type", "nope"}, {"args", json::object()}}});
        if (index == 2) throw std::runtime_error("connection reset");
        return operations();
    };
    WorkerAgent agent(options(), fake.transport());
    agent.start();
    fake.wait_until([&] { return fake.count("/poll") >= 3; });
    agent.stop();

    auto polls = fake.calls("/poll");
    check(polls.size() >= 3 && polls[2].body["results"].size() == 1 &&
              polls[2].body["results"][0]["id"] == "op-1",
          "results are resent after a failed poll");
    check(fake.count("/enroll") == 1, "a network error keeps the node identity");
}

static void test_reenrolls_when_the_node_is_unknown() {
    FakeCoordinator fake;
    fake.respond = [](const Call& c, int index, const CancelToken&) {
        if (c.url.find("/enroll") != std::string::npos) {
            return index == 1 ? enrolled("node-1", "secret-1") : enrolled("node-2", "secret-2");
        }
        if (index == 1) return error_reply(401, "invalid_token");
        return operations();
    };
    WorkerAgent agent(options(), fake.transport());
    agent.start();
    fake.wait_until([&] { return fake.calls("/nodes/node-2/poll").size() >= 1; });
    agent.stop();

    check(fake.count("/enroll") == 2, "a 401 on a poll leads to a new enrollment");
    check(!fake.calls("/nodes/node-2/poll").empty() &&
              fake.calls("/nodes/node-2/poll")[0].headers["Authorization"] == "Bearer secret-2",
          "polling continues with the new identity");
}

static void test_retries_a_rejected_join_token() {
    FakeCoordinator fake;
    fake.respond = [](const Call&, int, const CancelToken&) { return error_reply(401, "invalid_token"); };
    WorkerAgent agent(options(), fake.transport());
    agent.start();
    const bool retried = fake.wait_until([&] { return fake.count("/enroll") >= 3; });
    agent.stop();
    check(retried && fake.count("/poll") == 0 && agent.node_id().empty(),
          "a rejected join token is retried and never polls");
}

static void test_waits_for_a_held_name() {
    FakeCoordinator fake;
    fake.respond = [](const Call& c, int index, const CancelToken&) {
        if (c.url.find("/enroll") != std::string::npos) {
            return index <= 2 ? error_reply(409, "name_taken") : enrolled("node-1", "secret-1");
        }
        return operations();
    };
    WorkerAgent agent(options(), fake.transport());
    agent.start();
    const bool joined = fake.wait_until([&] { return fake.count("/poll") >= 1; });
    agent.stop();
    check(joined && fake.count("/enroll") == 3, "a held name is retried until enrollment succeeds");
}

static void test_joins_once_the_coordinator_is_reachable() {
    FakeCoordinator fake;
    fake.respond = [](const Call& c, int index, const CancelToken&) -> TransportReply {
        if (c.url.find("/enroll") != std::string::npos) {
            if (index <= 2) throw std::runtime_error("connection refused");
            return enrolled("node-1", "secret-1");
        }
        return operations();
    };
    WorkerAgent agent(options(), fake.transport());
    agent.start();
    const bool joined = fake.wait_until([&] { return fake.count("/poll") >= 1; });
    agent.stop();
    check(joined && fake.count("/enroll") == 3,
          "enrollment is retried until the coordinator can be reached");
}

static void test_a_slow_operation_does_not_stop_polling() {
    FakeCoordinator fake;
    fake.respond = [](const Call& c, int index, const CancelToken&) {
        if (c.url.find("/enroll") != std::string::npos) return enrolled("node-1", "secret-1");
        if (index == 1) return operations({{{"id", "op-1"}, {"type", "slow"}, {"args", json::object()}}});
        return operations();
    };
    std::atomic<bool> release{false};
    WorkerAgent agent(options(), fake.transport());
    agent.register_handler("slow", [&release](const json&) -> json {
        while (!release) std::this_thread::sleep_for(5ms);
        return {{"done", true}};
    });
    agent.start();
    const bool kept_polling = fake.wait_until([&] { return fake.count("/poll") >= 5; });
    const bool no_result_yet = [&] {
        for (const auto& p : fake.calls("/poll")) {
            if (!p.body["results"].empty()) return false;
        }
        return true;
    }();
    release = true;
    const bool delivered = fake.wait_until([&] {
        for (const auto& p : fake.calls("/poll")) {
            if (!p.body["results"].empty() && p.body["results"][0]["id"] == "op-1") return true;
        }
        return false;
    });
    agent.stop();
    check(kept_polling && no_result_yet, "polling continues while an operation runs");
    check(delivered, "the result is sent once the operation finishes");
}

static void test_coordinator_lost_on_401() {
    FakeCoordinator fake;
    fake.respond = [](const Call& c, int index, const CancelToken&) {
        if (c.url.find("/enroll") != std::string::npos) return enrolled("node-1", "secret-1");
        if (index == 1) return error_reply(401, "invalid_token");
        return operations();
    };
    std::atomic<int> lost{0};
    WorkerAgent agent(options(), fake.transport());
    agent.set_on_coordinator_lost([&lost](const std::string&) { ++lost; });
    agent.start();
    fake.wait_until([&] { return fake.count("/enroll") >= 2 && fake.count("/poll") >= 2; });
    agent.stop();
    check(lost == 1, "a 401 on a poll reports the coordinator lost once");
}

static void test_coordinator_lost_after_the_lease() {
    FakeCoordinator fake;
    fake.respond = [](const Call& c, int index, const CancelToken&) -> TransportReply {
        if (c.url.find("/enroll") != std::string::npos) {
            return {200, json{{"node_id", "node-1"}, {"node_token", "secret-1"},
                              {"poll_seconds", 1}, {"lease_seconds", 1}}.dump()};
        }
        if (index == 1) return operations();
        throw std::runtime_error("connection refused");
    };
    std::atomic<int> lost{0};
    std::string reason;
    std::mutex reason_mutex;
    WorkerAgent agent(options(), fake.transport());
    agent.set_on_coordinator_lost([&](const std::string& why) {
        std::lock_guard<std::mutex> lock(reason_mutex);
        reason = why;
        ++lost;
    });
    agent.start();
    const bool reported = fake.wait_until([&] { return lost.load() >= 1; }, 5000ms);
    std::this_thread::sleep_for(300ms);
    agent.stop();
    std::lock_guard<std::mutex> lock(reason_mutex);
    check(reported && lost == 1 && reason.find("no contact") != std::string::npos,
          "losing contact for longer than the lease reports the coordinator lost once");
    check(fake.count("/enroll") == 1, "the identity is kept while the coordinator is only unreachable");
}

static void test_stop_aborts_a_poll_in_flight() {
    FakeCoordinator fake;
    fake.respond = [](const Call& c, int, const CancelToken& cancel) -> TransportReply {
        if (c.url.find("/enroll") != std::string::npos) return enrolled("node-1", "secret-1");
        const auto deadline = Clock::now() + 10s;
        while (!cancel.cancelled() && Clock::now() < deadline) std::this_thread::sleep_for(5ms);
        throw std::runtime_error("cancelled");
    };
    WorkerAgent agent(options(), fake.transport());
    agent.start();
    fake.wait_until([&] { return fake.count("/poll") >= 1; });
    const auto started = Clock::now();
    agent.stop();
    check(Clock::now() - started < 1s, "stop() aborts a poll in flight promptly");
}

static void test_stop_interrupts_a_backoff() {
    FakeCoordinator fake;
    fake.respond = [](const Call&, int, const CancelToken&) -> TransportReply {
        throw std::runtime_error("connection refused");
    };
    WorkerAgentOptions o = options();
    o.initial_backoff = 10s;
    o.max_backoff = 10s;
    WorkerAgent agent(o, fake.transport());
    agent.start();
    fake.wait_until([&] { return fake.count("/enroll") >= 1; });
    const auto started = Clock::now();
    agent.stop();
    check(Clock::now() - started < 1s && fake.count("/enroll") == 1, "stop() interrupts a backoff wait");
}

int main() {
    test_enrolls_then_polls();
    test_runs_operations_and_reports_results();
    test_results_survive_a_failed_poll();
    test_reenrolls_when_the_node_is_unknown();
    test_retries_a_rejected_join_token();
    test_waits_for_a_held_name();
    test_joins_once_the_coordinator_is_reachable();
    test_a_slow_operation_does_not_stop_polling();
    test_coordinator_lost_on_401();
    test_coordinator_lost_after_the_lease();
    test_stop_aborts_a_poll_in_flight();
    test_stop_interrupts_a_backoff();
    std::printf("\n%d passed, %d failed\n", passed, failures);
    return failures == 0 ? 0 : 1;
}
