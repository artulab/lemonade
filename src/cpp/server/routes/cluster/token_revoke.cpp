#include "lemon/cluster/node_registry.h"
#include "lemon/server/api_route.h"
#include "lemon/server/shared_args.h"

namespace lemon {
namespace {

using ordered_json = nlohmann::ordered_json;

const RouteError kUnknownToken{404, "token_not_found", "`token` is not a live join token"};

using cluster_routes::kJoinToken;

class ClusterTokenRevokeRoute : public ApiRoute {
public:
    using ApiRoute::ApiRoute;

    RouteSpec spec() const override {
        RouteSpec s;
        s.id = "cluster.tokens_revoke";
        s.methods = {"POST"};
        s.paths = {"cluster/tokens/revoke"};
        s.prefixes = Prefixes::Internal;
        s.experimental = true;
        s.summary = "Revoke a join token";
        s.description =
            "Stops new enrollments with a join token. Workers that already enrolled with it keep "
            "their node tokens and keep working. Served only when `lemond` runs with "
            "`--role coordinator`.";
        s.notes = {"Success answers `204` with an empty body."};
        // In the body rather than the URL so the token stays out of access logs.
        s.args = {kJoinToken};

        RouteResponse response;
        response.format = ResponseFormat::Empty;
        s.responses = {response};

        RouteExample example;
        example.format = ResponseFormat::Empty;
        example.args = ordered_json::parse(R"({"token": "$cluster.tokens_create/token"})");
        example.setup = {{"cluster.tokens_create", ""}};
        s.examples = {example};
        s.errors = {kBodyNotJson, kArgMissing, kArgInvalid, kUnknownToken};
        s.error_format = ErrorFormat::OpenAi;
        s.request_format = RequestFormat::Json;
        return s;
    }

    void handle(RouteRequest& req, httplib::Response& res) override {
        if (!ctx_.node_registry->revoke_join_token(req.value(kJoinToken, ""))) {
            write_openai_error(res, kUnknownToken, "No live join token matches");
            return;
        }
        res.status = 204;
    }
};

} // namespace

std::unique_ptr<ApiRoute> make_cluster_token_revoke_route(ServerContext& ctx) {
    return std::make_unique<ClusterTokenRevokeRoute>(ctx);
}

} // namespace lemon
