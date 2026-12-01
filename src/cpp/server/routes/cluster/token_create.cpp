#include <chrono>

#include "lemon/cluster/node_registry.h"
#include "lemon/server/api_route.h"

namespace lemon {
namespace {

using json = nlohmann::json;
using ordered_json = nlohmann::ordered_json;

const RouteError kNegativeTtl{400, "invalid_request", "`ttl_seconds` is negative"};

const RouteArg kTtl{"ttl_seconds", ArgIn::JsonBody, {{"type", "integer"}}, false, Support::Available,
                    "Seconds the token stays valid. Omitted or `0`: it never expires and stays valid "
                    "until revoked."};

class ClusterTokenCreateRoute : public ApiRoute {
public:
    using ApiRoute::ApiRoute;

    RouteSpec spec() const override {
        RouteSpec s;
        s.id = "cluster.tokens_create";
        s.methods = {"POST"};
        s.paths = {"cluster/tokens"};
        s.prefixes = Prefixes::Internal;
        s.experimental = true;
        s.summary = "Create a join token";
        s.description =
            "Creates a token that workers pass to `POST /cluster/enroll` to join this coordinator. "
            "Any number of workers can enroll with one token. Served only when `lemond` runs with "
            "`--role coordinator`.";
        s.notes = {
            "Tokens live in the coordinator's memory, so a coordinator restart invalidates them.",
        };
        s.args = {kTtl};

        RouteResponse response;
        response.format = ResponseFormat::Json;
        response.schema = ordered_json::parse(R"({
            "type": "object",
            "required": ["token", "expires_in_seconds"],
            "properties": {
                "token": {"type": "string", "description": "The join token, 64 hexadecimal characters."},
                "expires_in_seconds": {"type": ["integer", "null"], "description": "Seconds until it expires; `null` when it never does."}
            }
        })");
        s.responses = {response};

        RouteExample example;
        example.format = ResponseFormat::Json;
        example.args = json::object();
        s.examples = {example};
        s.errors = {kBodyNotJson, kArgInvalid, kNegativeTtl};
        s.error_format = ErrorFormat::OpenAi;
        s.request_format = RequestFormat::OptionalJson;
        return s;
    }

    void handle(RouteRequest& req, httplib::Response& res) override {
        const long long ttl = req.value<long long>(kTtl, 0);
        if (ttl < 0) {
            write_openai_error(res, kNegativeTtl, "ttl_seconds must not be negative");
            return;
        }
        const std::string token = ctx_.node_registry->create_join_token(std::chrono::seconds(ttl));
        json body = {{"token", token},
                     {"expires_in_seconds", ttl == 0 ? json(nullptr) : json(ttl)}};
        res.set_content(body.dump(), "application/json");
    }
};

} // namespace

std::unique_ptr<ApiRoute> make_cluster_token_create_route(ServerContext& ctx) {
    return std::make_unique<ClusterTokenCreateRoute>(ctx);
}

} // namespace lemon
