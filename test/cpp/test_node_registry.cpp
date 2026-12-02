#include <chrono>
#include <cstdio>
#include <future>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
#include <lemon/cluster/node_registry.h>

using namespace std::chrono_literals;
using lemon::json;
using lemon::cluster::EnrollError;
using lemon::cluster::EnrollResult;
using lemon::cluster::NodeInfo;
using lemon::cluster::NodeRegistry;
using lemon::cluster::NodeRegistryOptions;
using lemon::cluster::NodeState;
using lemon::cluster::OperationResult;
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

struct FakeClock {
    Clock::time_point now = Clock::now();
    void advance(std::chrono::seconds s) { now += s; }
};

static NodeRegistryOptions make_options(FakeClock& clock) {
    NodeRegistryOptions o;
    o.local_name = "node-a";
    o.local_address = "10.0.0.1";
    o.lemonade_version = "1.2.3";
    o.poll_wait = 20s;
    o.lease = 60s;
    o.max_operations_per_node = 2;
    o.clock = [&clock] { return clock.now; };
    return o;
}

static const NodeInfo* find_by_name(const std::vector<NodeInfo>& nodes, const std::string& name) {
    for (const auto& n : nodes) {
        if (n.name == name) return &n;
    }
    return nullptr;
}

template <typename F>
static bool throws_invalid_argument(F f) {
    try { f(); } catch (const std::invalid_argument&) { return true; } catch (...) {}
    return false;
}

template <typename F>
static bool throws_runtime_error(F f) {
    try { f(); } catch (const std::invalid_argument&) { return false; } catch (const std::runtime_error&) { return true; } catch (...) {}
    return false;
}

static void test_local_node() {
    FakeClock clock;
    NodeRegistry reg(make_options(clock));
    auto nodes = reg.list();
    check(nodes.size() == 1 && nodes[0].local && nodes[0].name == "node-a" &&
              nodes[0].state == NodeState::Online && nodes[0].address == "10.0.0.1",
          "registry starts with the local node, online");
    clock.advance(3600s);
    reg.expire();
    check(reg.list()[0].state == NodeState::Online, "local node never expires");
    check(!reg.authenticate(nodes[0].id, ""), "local node cannot authenticate as a worker");
}

static void test_join_tokens() {
    FakeClock clock;
    NodeRegistry reg(make_options(clock));
    const std::string t1 = reg.create_join_token(600s);
    const std::string t2 = reg.create_join_token(600s);
    check(t1.size() == 64 && t1.find_first_not_of("0123456789abcdef") == std::string::npos,
          "token is 64 hex characters");
    check(t1 != t2, "tokens are distinct");

    check(reg.enroll(t1, "node-b", "1.2.3", "10.0.0.2").error == EnrollError::None,
          "token admits a node");
    check(reg.enroll(t1, "node-c", "1.2.3", "10.0.0.3").error == EnrollError::None,
          "token can be reused before it expires");
    check(reg.enroll("not-a-token", "node-d", "1.2.3", "10.0.0.4").error == EnrollError::InvalidToken,
          "unknown token is refused");

    clock.advance(601s);
    check(reg.enroll(t1, "node-d", "1.2.3", "10.0.0.4").error == EnrollError::InvalidToken,
          "token with a TTL is refused after it expires");
    check(throws_invalid_argument([&] { reg.create_join_token(-1s); }), "negative TTL throws");
}

static void test_join_tokens_without_ttl() {
    FakeClock clock;
    NodeRegistry reg(make_options(clock));
    const std::string forever = reg.create_join_token();
    const std::string zero = reg.create_join_token(0s);

    clock.advance(std::chrono::hours(24 * 365));
    reg.expire();
    check(reg.enroll(forever, "node-b", "1.2.3", "10.0.0.2").error == EnrollError::None,
          "token without a TTL still works a year later");
    check(reg.enroll(zero, "node-c", "1.2.3", "10.0.0.3").error == EnrollError::None,
          "a TTL of 0 also means no expiry");

    EnrollResult d = reg.enroll(forever, "node-d", "1.2.3", "10.0.0.4");
    check(reg.revoke_join_token(forever), "revoking a known token succeeds");
    check(reg.enroll(forever, "node-e", "1.2.3", "10.0.0.5").error == EnrollError::InvalidToken,
          "a revoked token is refused");
    check(reg.authenticate(d.node_id, d.node_token) &&
              reg.heartbeat(d.node_id, json::object(), {}),
          "nodes enrolled with a revoked token keep working");
    check(!reg.revoke_join_token(forever), "revoking twice returns false");
    check(!reg.revoke_join_token("not-a-token"), "revoking an unknown token returns false");
    check(reg.enroll(zero, "node-e", "1.2.3", "10.0.0.5").error == EnrollError::None,
          "revoking one token leaves the others valid");
}

static void test_enroll_checks() {
    FakeClock clock;
    NodeRegistry reg(make_options(clock));
    const std::string token = reg.create_join_token(600s);

    EnrollResult r = reg.enroll(token, "node-b", "9.9.9", "10.0.0.2");
    check(r.error == EnrollError::VersionMismatch && r.message.find("9.9.9") != std::string::npos,
          "version mismatch is refused with both versions named");
    for (const char* bad : {"", "a,b", "name with space", "x/y"}) {
        check(reg.enroll(token, bad, "1.2.3", "10.0.0.2").error == EnrollError::InvalidName,
              "invalid name is refused");
    }
    check(reg.enroll(token, "node-a", "1.2.3", "10.0.0.2").error == EnrollError::NameTaken,
          "the local node's name is taken");

    r = reg.enroll(token, "node-b", "1.2.3", "10.0.0.2");
    check(r.error == EnrollError::None && !r.node_id.empty() && r.node_token.size() == 64,
          "enrollment returns a node id and token");
    auto nodes = reg.list();
    const NodeInfo* b = find_by_name(nodes, "node-b");
    check(b && b->address == "10.0.0.2" && b->lemonade_version == "1.2.3" && !b->local,
          "enrolled node records its observed address and version");
    check(reg.enroll(token, "node-b", "1.2.3", "10.0.0.9").error == EnrollError::NameTaken,
          "a name held by an online node is refused");

    clock.advance(61s);
    reg.expire();
    EnrollResult again = reg.enroll(token, "node-b", "1.2.3", "10.0.0.9");
    check(again.error == EnrollError::None && again.node_id != r.node_id,
          "a name held by an offline node is taken over");
    nodes = reg.list();
    b = find_by_name(nodes, "node-b");
    check(nodes.size() == 2 && b && b->id == again.node_id && b->address == "10.0.0.9" &&
              b->state == NodeState::Online,
          "the takeover replaces the old entry");
    check(!reg.authenticate(r.node_id, r.node_token), "the replaced node's token no longer works");
}

static void test_authenticate_and_heartbeat() {
    FakeClock clock;
    NodeRegistry reg(make_options(clock));
    EnrollResult r = reg.enroll(reg.create_join_token(600s), "node-b", "1.2.3", "10.0.0.2");

    check(reg.authenticate(r.node_id, r.node_token), "correct node token authenticates");
    std::string wrong = r.node_token;
    wrong[0] = wrong[0] == 'a' ? 'b' : 'a';
    check(!reg.authenticate(r.node_id, wrong), "wrong node token fails");
    check(!reg.authenticate("node-unknown", r.node_token), "unknown node id fails");

    check(!reg.heartbeat("node-unknown", json::object(), {}), "heartbeat from an unknown node is refused");
    json status = {{"processes", json::array({{{"type", "rpc_start"}, {"pid", 42}}})}};
    check(reg.heartbeat(r.node_id, status, {}), "heartbeat is accepted");
    check(find_by_name(reg.list(), "node-b")->status == status, "status is stored as reported");

    clock.advance(61s);
    reg.expire();
    check(find_by_name(reg.list(), "node-b")->state == NodeState::Offline,
          "node goes offline after the lease");
    reg.heartbeat(r.node_id, json(), {});
    auto nodes = reg.list();
    const NodeInfo* b = find_by_name(nodes, "node-b");
    check(b && b->state == NodeState::Online && b->status == status,
          "a later heartbeat brings it back online and keeps the last status");
}

static void test_enqueue_rules() {
    FakeClock clock;
    NodeRegistry reg(make_options(clock));
    EnrollResult r = reg.enroll(reg.create_join_token(600s), "node-b", "1.2.3", "10.0.0.2");

    check(throws_invalid_argument([&] { reg.enqueue("node-unknown", "rpc_start", {}); }),
          "enqueue to an unknown node throws invalid_argument");
    check(throws_invalid_argument([&] { reg.enqueue("local", "rpc_start", {}); }),
          "enqueue to the local node throws invalid_argument");

    const std::string op1 = reg.enqueue(r.node_id, "rpc_start", {{"port", 50052}});
    const std::string op2 = reg.enqueue(r.node_id, "rpc_stop", json::object());
    check(!op1.empty() && op1 != op2, "operations get distinct ids");
    check(throws_runtime_error([&] { reg.enqueue(r.node_id, "rpc_stop", {}); }),
          "a full queue throws runtime_error");

    auto ops = reg.take_operations(r.node_id, 0ms);
    check(ops.size() == 2 && ops[0].id == op1 && ops[0].type == "rpc_start" &&
              ops[0].args["port"] == 50052,
          "queued operations are delivered in order with their arguments");
    check(reg.take_operations(r.node_id, 0ms).empty(), "operations are delivered once");
    check(throws_runtime_error([&] { reg.enqueue(r.node_id, "rpc_stop", {}); }),
          "operations awaiting results still count toward the limit");

    clock.advance(61s);
    reg.expire();
    check(throws_runtime_error([&] { reg.enqueue(r.node_id, "rpc_start", {}); }),
          "enqueue to an offline node throws runtime_error");
}

static void test_long_poll() {
    FakeClock clock;
    NodeRegistry reg(make_options(clock));
    EnrollResult r = reg.enroll(reg.create_join_token(600s), "node-b", "1.2.3", "10.0.0.2");

    auto start = Clock::now();
    check(reg.take_operations(r.node_id, 100ms).empty() && Clock::now() - start >= 90ms,
          "an idle poll returns empty after its wait");

    start = Clock::now();
    auto poll = std::async(std::launch::async, [&] { return reg.take_operations(r.node_id, 5000ms); });
    std::this_thread::sleep_for(50ms);
    reg.enqueue(r.node_id, "rpc_start", json::object());
    auto ops = poll.get();
    check(ops.size() == 1 && Clock::now() - start < 2000ms, "enqueue wakes a waiting poll");

    start = Clock::now();
    check(reg.take_operations("node-unknown", 5000ms).empty() && Clock::now() - start < 1000ms,
          "a poll for an unknown node returns at once");
}

static void test_results() {
    FakeClock clock;
    NodeRegistry reg(make_options(clock));
    const std::string token = reg.create_join_token(600s);
    EnrollResult b = reg.enroll(token, "node-b", "1.2.3", "10.0.0.2");
    EnrollResult c = reg.enroll(token, "node-c", "1.2.3", "10.0.0.3");

    const std::string op = reg.enqueue(b.node_id, "rpc_start", json::object());
    reg.take_operations(b.node_id, 0ms);
    auto waiter = std::async(std::launch::async, [&] { return reg.wait_result(op, 5000ms); });
    std::this_thread::sleep_for(50ms);

    OperationResult wrong_node{op, true, {{"from", "node-c"}}, ""};
    reg.heartbeat(c.node_id, json::object(), {wrong_node});
    OperationResult res{op, true, {{"endpoint", "10.0.0.2:50052"}}, ""};
    reg.heartbeat(b.node_id, json::object(), {res, OperationResult{"op-999", true, {}, ""}});
    auto got = waiter.get();
    check(got && got->ok && got->data["endpoint"] == "10.0.0.2:50052",
          "a result from the owning node reaches wait_result; others are ignored");
    check(!reg.wait_result(op, 0ms), "a result is handed out once");

    const std::string op2 = reg.enqueue(b.node_id, "rpc_stop", json::object());
    auto start = Clock::now();
    check(!reg.wait_result(op2, 100ms) && Clock::now() - start >= 90ms, "wait_result times out");
    reg.heartbeat(b.node_id, json::object(), {OperationResult{op2, true, {}, ""}});
    check(!reg.wait_result(op2, 0ms), "a result after the timeout is dropped");

    const std::string op_sliced = reg.enqueue(b.node_id, "rpc_start", json::object());
    check(!reg.wait_result(op_sliced, 10ms, false) && reg.operation_pending(op_sliced),
          "a sliced wait keeps the operation pending");
    reg.heartbeat(b.node_id, json::object(), {OperationResult{op_sliced, true, {}, ""}});
    check(reg.wait_result(op_sliced, 10ms, false).has_value() && !reg.operation_pending(op_sliced),
          "a sliced wait still receives the result");

    const std::string op3 = reg.enqueue(b.node_id, "rpc_start", json::object());
    auto lost = std::async(std::launch::async, [&] { return reg.wait_result(op3, 5000ms); });
    std::this_thread::sleep_for(50ms);
    start = Clock::now();
    clock.advance(61s);
    reg.heartbeat(c.node_id, json::object(), {});
    reg.expire();
    check(!lost.get() && Clock::now() - start < 2000ms,
          "a waiter is released when its node goes offline");
    check(!reg.operation_pending(op3), "an offline node's operation is no longer pending");
}

static void test_shutdown() {
    FakeClock clock;
    NodeRegistry reg(make_options(clock));
    EnrollResult r = reg.enroll(reg.create_join_token(600s), "node-b", "1.2.3", "10.0.0.2");
    const std::string op = reg.enqueue(r.node_id, "rpc_start", json::object());
    reg.take_operations(r.node_id, 0ms);

    auto start = Clock::now();
    auto poll = std::async(std::launch::async, [&] { return reg.take_operations(r.node_id, 10000ms); });
    auto result = std::async(std::launch::async, [&] { return reg.wait_result(op, 10000ms); });
    std::this_thread::sleep_for(50ms);
    reg.shutdown();
    check(poll.get().empty() && !result.get() && Clock::now() - start < 2000ms,
          "shutdown releases waiting calls");
    check(throws_runtime_error([&] { reg.enqueue(r.node_id, "rpc_start", {}); }),
          "enqueue after shutdown throws");
}

int main() {
    test_local_node();
    test_join_tokens();
    test_join_tokens_without_ttl();
    test_enroll_checks();
    test_authenticate_and_heartbeat();
    test_enqueue_rules();
    test_long_poll();
    test_results();
    test_shutdown();
    std::printf("\n%d passed, %d failed\n", passed, failures);
    return failures == 0 ? 0 : 1;
}
