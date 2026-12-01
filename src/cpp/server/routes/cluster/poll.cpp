#include <algorithm>
#include <chrono>
#include <vector>

#include "lemon/cluster/node_registry.h"
#include "lemon/server/api_route.h"

namespace lemon {
namespace {

using json = nlohmann::json;
using ordered_json = nlohmann::ordered_json;

const RouteError kInvalidNodeToken{
    401, "invalid_token", "The bearer token does not belong to node `id`, or `id` is unknown"};
const RouteError kBadWait{400, "invalid_request", "`wait_seconds` is negative"};
const RouteError kMalformedResults{
    400, "invalid_request", "An entry of `results` lacks a string `id` or a boolean `ok`"};

const RouteArg kId{"id", ArgIn::Path, {{"type", "string"}}, true, Support::Available,
                   "The node id from `POST /cluster/enroll`."};
const RouteArg kStatus{"status", ArgIn::JsonBody, {{"type", "object"}}, false, Support::Available,
                       "The node's current status, stored as sent. Omitted: the last status stays."};
const RouteArg kResults{"results", ArgIn::JsonBody, {{"type", "array"}}, false, Support::Available,
                        "Results of operations the node ran: `{id, ok, data, error}` each."};
const RouteArg kWait{"wait_seconds", ArgIn::JsonBody, {{"type", "integer"}}, false,
                     Support::Available,
                     "Longest time to wait for operations, capped at the coordinator's "
                     "`poll_seconds`. Omitted: `poll_seconds`."};

std::string bearer_token(const httplib::Request& req) {
    const std::string value = req.get_header_value("Authorization");
    const std::string prefix = "Bearer ";
    return value.rfind(prefix, 0) == 0 ? value.substr(prefix.size()) : "";
}

bool parse_results(const json& entries, std::vector<cluster::OperationResult>& out) {
    for (const auto& entry : entries) {
        if (!entry.is_object() || !entry.contains("id") || !entry["id"].is_string() ||
            !entry.contains("ok") || !entry["ok"].is_boolean()) {
            return false;
        }
        cluster::OperationResult r;
        r.id = entry["id"].get<std::string>();
        r.ok = entry["ok"].get<bool>();
        r.data = entry.value("data", json());
        if (entry.contains("error") && entry["error"].is_string()) {
            r.error = entry["error"].get<std::string>();
        }
        out.push_back(std::move(r));
    }
    return true;
}

class ClusterPollRoute : public ApiRoute {
public:
    using ApiRoute::ApiRoute;

    RouteSpec spec() const override {
        RouteSpec s;
        s.id = "cluster.poll";
        s.methods = {"POST"};
        s.paths = {"/cluster/nodes/{id}/poll"};
        s.prefixes = Prefixes::Root;
        s.experimental = true;
        s.summary = "Report a worker's status and wait for operations";
        s.description =
            "Called by an enrolled worker in a loop. Records its status and the results of "
            "operations it ran, then waits until operations are queued for it or the wait ends, "
            "and returns them. Authenticated by the node token in `Authorization: Bearer`. "
            "Served only when `lemond` runs with `--role coordinator`.";
        s.notes = {
            "Each returned operation is delivered once. A node that stops polling is marked "
            "offline after `lease_seconds`; its next poll brings it back online.",
        };
        s.args = {kId, kStatus, kResults, kWait};

        RouteResponse response;
        response.format = ResponseFormat::Json;
        response.schema = ordered_json::parse(R"({
            "type": "object",
            "required": ["operations"],
            "properties": {
                "operations": {"type": "array", "description": "Operations to run, in order.", "items": {
                    "type": "object",
                    "required": ["id", "type", "args"],
                    "properties": {
                        "id": {"type": "string", "description": "Echo it in the result."},
                        "type": {"type": "string", "description": "What to do, such as `rpc_start`."},
                        "args": {"description": "Arguments for the operation."}
                    }
                }}
            }
        })");
        s.responses = {response};
        s.errors = {kBodyNotJson, kArgInvalid, kInvalidNodeToken, kBadWait, kMalformedResults};
        s.error_format = ErrorFormat::OpenAi;
        s.request_format = RequestFormat::OptionalJson;
        return s;
    }

    void handle(RouteRequest& req, httplib::Response& res) override {
        cluster::NodeRegistry& registry = *ctx_.node_registry;
        const std::string node_id = req.value(kId, "");
        if (!registry.authenticate(node_id, bearer_token(req.http))) {
            write_openai_error(res, kInvalidNodeToken, "Invalid node id or node token",
                               "authentication_error");
            return;
        }

        const long long poll_seconds = registry.poll_wait().count();
        const long long wait = req.value<long long>(kWait, poll_seconds);
        if (wait < 0) {
            write_openai_error(res, kBadWait, "wait_seconds must not be negative");
            return;
        }
        std::vector<cluster::OperationResult> results;
        if (req.has(kResults) && !parse_results(req.arg(kResults), results)) {
            write_openai_error(res, kMalformedResults,
                               "Each result needs a string id and a boolean ok");
            return;
        }

        registry.heartbeat(node_id, req.has(kStatus) ? req.arg(kStatus) : json(), results);
        const auto operations = registry.take_operations(
            node_id, std::chrono::seconds(std::min(wait, poll_seconds)));

        json list = json::array();
        for (const auto& op : operations) {
            list.push_back({{"id", op.id}, {"type", op.type}, {"args", op.args}});
        }
        res.set_content(json{{"operations", list}}.dump(), "application/json");
    }
};

} // namespace

std::unique_ptr<ApiRoute> make_cluster_poll_route(ServerContext& ctx) {
    return std::make_unique<ClusterPollRoute>(ctx);
}

} // namespace lemon
