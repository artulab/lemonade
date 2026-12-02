#include "lemon/cluster/cluster_manager.h"
#include "lemon/server/api_route.h"

namespace lemon {
namespace {

using json = nlohmann::json;
using ordered_json = nlohmann::ordered_json;

const RouteError kDeploymentNotFound{404, "deployment_not_found", "No deployment is named `name`"};

const RouteArg kName{"name", ArgIn::Path, {{"type", "string"}}, true, Support::Available,
                     "The deployment name; it is served as the model `cluster.<name>`."};

class ClusterDeploymentGetRoute : public ApiRoute {
public:
    using ApiRoute::ApiRoute;

    RouteSpec spec() const override {
        RouteSpec s;
        s.id = "cluster.deployments_get";
        s.methods = {"GET"};
        s.paths = {"cluster/deployments/{name}"};
        s.prefixes = Prefixes::Internal;
        s.experimental = true;
        s.summary = "Get a deployment's status";
        s.description =
            "Reports a cluster deployment's state, each node's part in it, and any error. "
            "Served only when `lemond` runs with `--role coordinator`.";
        s.notes = {
            "States: `validating`, `preparing` (RPC servers starting on the workers), `starting` "
            "(the model loading on the coordinator), `serving`, `stopping`, then `stopped` or "
            "`failed`. A finished deployment stays readable until a new one takes its name.",
        };
        s.args = {kName};

        RouteResponse response;
        response.format = ResponseFormat::Json;
        response.schema = ordered_json::parse(R"({
            "type": "object",
            "required": ["name", "model", "engine", "alias", "backend", "state", "error", "head_args",
                         "notes", "nodes", "created_at", "updated_at"],
            "properties": {
                "name": {"type": "string", "description": "The deployment name."},
                "model": {"type": "string", "description": "The model it serves."},
                "engine": {"type": "string", "description": "`llamacpp-rpc`."},
                "alias": {"type": "string", "description": "The model name clients use, `cluster.<name>`."},
                "backend": {"type": "string", "description": "The llama.cpp backend on every node."},
                "state": {"enum": ["validating", "preparing", "starting", "serving", "stopping", "stopped", "failed"], "description": "Where the deployment is in its lifecycle."},
                "error": {"type": "string", "description": "Why it failed; empty otherwise."},
                "head_args": {"type": "string", "description": "The llama-server arguments the coordinator loaded the model with."},
                "notes": {"type": "array", "items": {"type": "string"}, "description": "Adjustments the coordinator made, such as turning flash attention off."},
                "nodes": {"type": "array", "description": "Each node in the deployment.", "items": {
                    "type": "object",
                    "required": ["name", "node_id", "address", "local", "state", "endpoint", "error"],
                    "properties": {
                        "name": {"type": "string", "description": "Node name."},
                        "node_id": {"type": "string", "description": "Node id; `local` for the coordinator."},
                        "address": {"type": "string", "description": "The node's address."},
                        "local": {"type": "boolean", "description": "True for the coordinator, which runs the model."},
                        "state": {"type": "string", "description": "`head` for the coordinator; for a worker `pending`, `preparing`, `ready`, `failed`, `stopping`, `stopped` or `cleanup_pending`."},
                        "endpoint": {"type": "string", "description": "The worker's RPC server, once ready."},
                        "error": {"type": "string", "description": "Why the node failed, if it did."}
                    }
                }},
                "created_at": {"type": "integer", "description": "Unix time the deployment was created."},
                "updated_at": {"type": "integer", "description": "Unix time of its last change."}
            }
        })");
        s.responses = {response};
        s.errors = {kDeploymentNotFound};
        s.error_format = ErrorFormat::OpenAi;
        return s;
    }

    void handle(RouteRequest& req, httplib::Response& res) override {
        const std::string name = req.value(kName, "");
        auto status = ctx_.cluster_manager->status(name);
        if (!status) {
            write_openai_error(res, kDeploymentNotFound, "No deployment named '" + name + "'");
            return;
        }
        res.set_content(status->to_json().dump(), "application/json");
    }
};

} // namespace

std::unique_ptr<ApiRoute> make_cluster_deployments_get_route(ServerContext& ctx) {
    return std::make_unique<ClusterDeploymentGetRoute>(ctx);
}

} // namespace lemon
