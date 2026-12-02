#include "lemon/cluster/cluster_manager.h"
#include "lemon/server/api_route.h"
#include "lemon/server/shared_args.h"

namespace lemon {
namespace {

using ordered_json = nlohmann::ordered_json;
using cluster_routes::kDeploymentName;

const RouteError kDeploymentNotFound{404, "deployment_not_found", "No deployment is named `name`"};

class ClusterDeploymentDeleteRoute : public ApiRoute {
public:
    using ApiRoute::ApiRoute;

    RouteSpec spec() const override {
        RouteSpec s;
        s.id = "cluster.deployments_delete";
        s.methods = {"DELETE"};
        s.paths = {"cluster/deployments/{name}"};
        s.prefixes = Prefixes::Internal;
        s.experimental = true;
        s.summary = "Stop a deployment";
        s.description =
            "Stops a deployment: removes `cluster.<name>`, unloads the model on the coordinator "
            "and stops the workers' RPC servers. The request returns at once; follow the "
            "deployment until `stopped`. Repeating it is safe. Served only when `lemond` runs "
            "with `--role coordinator`.";
        s.notes = {
            "A worker that cannot confirm is shown as `cleanup_pending`; it stops its RPC server "
            "on its own once it loses contact with the coordinator.",
        };
        s.args = {kDeploymentName};

        RouteResponse response;
        response.format = ResponseFormat::Json;
        response.schema = ordered_json::parse(R"({
            "type": "object",
            "description": "The deployment's status when the stop was requested.",
            "required": ["name", "state"]
        })");
        s.responses = {response};
        s.errors = {kDeploymentNotFound};
        s.error_format = ErrorFormat::OpenAi;
        return s;
    }

    void handle(RouteRequest& req, httplib::Response& res) override {
        const std::string name = req.value(kDeploymentName, "");
        if (!ctx_.cluster_manager->stop(name)) {
            write_openai_error(res, kDeploymentNotFound, "No deployment named '" + name + "'");
            return;
        }
        res.status = 202;
        res.set_content(ctx_.cluster_manager->status(name)->to_json().dump(), "application/json");
    }
};

} // namespace

std::unique_ptr<ApiRoute> make_cluster_deployments_delete_route(ServerContext& ctx) {
    return std::make_unique<ClusterDeploymentDeleteRoute>(ctx);
}

} // namespace lemon
