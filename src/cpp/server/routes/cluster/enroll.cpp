#include "lemon/cluster/node_registry.h"
#include "lemon/server/api_route.h"
#include "lemon/server/shared_args.h"

namespace lemon {
namespace {

using json = nlohmann::json;
using ordered_json = nlohmann::ordered_json;

const RouteError kInvalidToken{401, "invalid_token", "`token` is unknown, revoked or expired"};
const RouteError kInvalidName{400, "invalid_name", "`name` breaks the node name rule"};
const RouteError kVersionMismatch{409, "version_mismatch",
                                  "`lemonade_version` differs from the coordinator's"};
const RouteError kNameTaken{409, "name_taken", "An online node already uses `name`"};

using cluster_routes::kJoinToken;

const RouteArg kName{"name", ArgIn::JsonBody, {{"type", "string"}}, true, Support::Available,
                     "Node name: 1-64 characters from A-Z, a-z, 0-9, `.`, `_` and `-`."};
const RouteArg kVersion{"lemonade_version", ArgIn::JsonBody, {{"type", "string"}}, true,
                        Support::Available, "The worker's Lemonade version; must equal the coordinator's."};

// A dual-stack listener reports IPv4 peers as ::ffff:a.b.c.d. The address is later
// handed to the worker as its bind address, so it must be the plain IPv4 form.
std::string normalize_address(const std::string& address) {
    const std::string prefix = "::ffff:";
    if (address.rfind(prefix, 0) == 0 && address.find('.') != std::string::npos) {
        return address.substr(prefix.size());
    }
    return address;
}

class ClusterEnrollRoute : public ApiRoute {
public:
    using ApiRoute::ApiRoute;

    RouteSpec spec() const override {
        RouteSpec s;
        s.id = "cluster.enroll";
        s.methods = {"POST"};
        s.paths = {"/cluster/enroll"};
        s.prefixes = Prefixes::Root;
        s.experimental = true;
        s.summary = "Enroll a worker";
        s.description =
            "Adds a worker to the cluster in exchange for a join token, and returns the node id "
            "and node token the worker polls with. The address the request came from is recorded "
            "as the worker's address. Served only when `lemond` runs with `--role coordinator`.";
        s.notes = {
            "The route is outside `/internal/` so workers need no admin key; the join token is "
            "the credential. A name held by an offline node is taken over by the new enrollment.",
        };
        s.args = {kJoinToken, kName, kVersion};

        RouteResponse response;
        response.format = ResponseFormat::Json;
        response.schema = ordered_json::parse(R"({
            "type": "object",
            "required": ["node_id", "node_token", "poll_seconds", "lease_seconds"],
            "properties": {
                "node_id": {"type": "string", "description": "Id for the poll URL."},
                "node_token": {"type": "string", "description": "Bearer token for every poll."},
                "poll_seconds": {"type": "integer", "description": "Longest time a poll waits for operations."},
                "lease_seconds": {"type": "integer", "description": "The node is marked offline after this long without a poll."}
            }
        })");
        s.responses = {response};
        s.errors = {kBodyNotJson, kArgMissing, kArgInvalid, kInvalidToken, kInvalidName,
                    kVersionMismatch, kNameTaken};
        s.error_format = ErrorFormat::OpenAi;
        s.request_format = RequestFormat::Json;
        return s;
    }

    void handle(RouteRequest& req, httplib::Response& res) override {
        cluster::NodeRegistry& registry = *ctx_.node_registry;
        const cluster::EnrollResult result =
            registry.enroll(req.value(kJoinToken, ""), req.value(kName, ""), req.value(kVersion, ""),
                            normalize_address(req.http.remote_addr));
        switch (result.error) {
            case cluster::EnrollError::None:
                break;
            case cluster::EnrollError::InvalidToken:
                write_openai_error(res, kInvalidToken, result.message, "authentication_error");
                return;
            case cluster::EnrollError::InvalidName:
                write_openai_error(res, kInvalidName, result.message);
                return;
            case cluster::EnrollError::VersionMismatch:
                write_openai_error(res, kVersionMismatch, result.message);
                return;
            case cluster::EnrollError::NameTaken:
                write_openai_error(res, kNameTaken, result.message);
                return;
        }
        json body = {{"node_id", result.node_id},
                     {"node_token", result.node_token},
                     {"poll_seconds", registry.poll_wait().count()},
                     {"lease_seconds", registry.lease().count()}};
        res.set_content(body.dump(), "application/json");
    }
};

} // namespace

std::unique_ptr<ApiRoute> make_cluster_enroll_route(ServerContext& ctx) {
    return std::make_unique<ClusterEnrollRoute>(ctx);
}

} // namespace lemon
