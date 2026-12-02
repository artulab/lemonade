#include "lemon/cluster/cluster_manager.h"
#include "lemon/server/api_route.h"

namespace lemon {
namespace {

using json = nlohmann::json;
using ordered_json = nlohmann::ordered_json;

const RouteError kInvalidDeployment{
    400, "invalid_deployment",
    "The request names an unknown engine, model or node, a model that does not use llama.cpp, an "
    "unusable backend, or leaves out `ctx_size`"};
const RouteError kDeploymentConflict{
    409, "deployment_conflict", "Another deployment is active, or a named node is offline"};

const RouteArg kName{"name", ArgIn::JsonBody, {{"type", "string"}}, true, Support::Available,
                     "Deployment name: 1-64 characters from A-Z, a-z, 0-9, `.`, `_` and `-`. "
                     "The model is served as `cluster.<name>`."};
const RouteArg kModel{"model", ArgIn::JsonBody, {{"type", "string"}}, true, Support::Available,
                      "A llama.cpp model registered on the coordinator."};
const RouteArg kNodes{"nodes", ArgIn::JsonBody, {{"type", "array"}, {"items", {{"type", "string"}}}}, true,
                      Support::Available,
                      "Names of the nodes to use, from `GET /internal/cluster/nodes`. At least one "
                      "must be a worker; naming the coordinator is allowed."};
const RouteArg kCtxSize{"ctx_size", ArgIn::JsonBody, {{"type", "integer"}}, true, Support::Available,
                        "Context size. Required, because the coordinator cannot size it from the "
                        "memory of the other nodes."};
const RouteArg kEngine{"engine", ArgIn::JsonBody, {{"type", "string"}}, true, Support::Available,
                       "How the model is spread over the nodes. The only engine is `llamacpp-rpc`."};
const RouteArg kEngineOptions{
    "engine_options", ArgIn::JsonBody, {{"type", "object"}}, false, Support::Available,
    "For `llamacpp-rpc`: `llamacpp_backend` (default: the backend a load would use), "
    "`llamacpp_args` (extra `llama-server` arguments; `--rpc` is set by the deployment) and "
    "`rpc_cache` (cache large tensors on each worker; default `true`)."};

class ClusterDeploymentCreateRoute : public ApiRoute {
public:
    using ApiRoute::ApiRoute;

    RouteSpec spec() const override {
        RouteSpec s;
        s.id = "cluster.deployments_create";
        s.methods = {"POST"};
        s.paths = {"cluster/deployments"};
        s.prefixes = Prefixes::Internal;
        s.experimental = true;
        s.summary = "Deploy a model across cluster nodes";
        s.description =
            "Starts an RPC server on each named worker, then loads the model on the coordinator "
            "with `--rpc` pointing at them, so one model spans several machines. The request "
            "returns as soon as it is accepted; follow it with "
            "`GET /internal/cluster/deployments/{name}`. Once `serving`, the model answers "
            "inference requests as `cluster.<name>`. Served only when `lemond` runs with "
            "`--role coordinator`.";
        s.notes = {
            "One deployment is active at a time. Every node must run the same llama.cpp backend "
            "version; workers install the coordinator's. With a ROCm backend, flash attention is "
            "turned off on the coordinator unless `llamacpp_args` sets it.",
        };
        s.args = {kName, kModel, kNodes, kCtxSize, kEngine, kEngineOptions};

        RouteResponse response;
        response.format = ResponseFormat::Json;
        response.schema = ordered_json::parse(R"({
            "type": "object",
            "description": "The deployment's first status, as `GET /internal/cluster/deployments/{name}` returns it.",
            "required": ["name", "state", "alias", "nodes"]
        })");
        s.responses = {response};
        s.errors = {kBodyNotJson, kArgMissing, kArgInvalid, kInvalidDeployment, kDeploymentConflict};
        s.error_format = ErrorFormat::OpenAi;
        s.request_format = RequestFormat::Json;
        return s;
    }

    void handle(RouteRequest& req, httplib::Response& res) override {
        cluster::DeploymentSpec spec;
        spec.name = req.value(kName, "");
        spec.model = req.value(kModel, "");
        spec.ctx_size = req.value<int>(kCtxSize, 0);
        spec.engine = req.value(kEngine, "");
        if (req.has(kEngineOptions)) {
            spec.engine_options = req.arg(kEngineOptions);
        }
        for (const auto& node : req.arg(kNodes)) {
            if (!node.is_string()) {
                write_openai_error(res, kInvalidDeployment, "nodes must be a list of node names");
                return;
            }
            spec.nodes.push_back(node.get<std::string>());
        }
        try {
            const cluster::DeploymentStatus status = ctx_.cluster_manager->deploy(spec);
            res.status = 202;
            res.set_content(status.to_json().dump(), "application/json");
        } catch (const cluster::DeploymentRejected& e) {
            const bool conflict = e.kind == cluster::DeploymentRejected::Kind::Conflict;
            write_openai_error(res, conflict ? kDeploymentConflict : kInvalidDeployment, e.what());
        }
    }
};

} // namespace

std::unique_ptr<ApiRoute> make_cluster_deployments_create_route(ServerContext& ctx) {
    return std::make_unique<ClusterDeploymentCreateRoute>(ctx);
}

} // namespace lemon
