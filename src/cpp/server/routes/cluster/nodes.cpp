#include <chrono>

#include "lemon/cluster/node_registry.h"
#include "lemon/server/api_route.h"

namespace lemon {
namespace {

using json = nlohmann::json;
using ordered_json = nlohmann::ordered_json;

class ClusterNodesRoute : public ApiRoute {
public:
    using ApiRoute::ApiRoute;

    RouteSpec spec() const override {
        RouteSpec s;
        s.id = "cluster.nodes";
        s.methods = {"GET"};
        s.paths = {"cluster/nodes"};
        s.prefixes = Prefixes::Internal;
        s.experimental = true;
        s.summary = "List the nodes of the cluster";
        s.description =
            "Lists every node this coordinator knows: itself first, then each enrolled worker. "
            "Served only when `lemond` runs with `--role coordinator`.";
        s.notes = {
            "A worker that has not polled within the lease is reported `offline`; a later poll "
            "brings it back `online`.",
        };

        RouteResponse response;
        response.format = ResponseFormat::Json;
        response.schema = ordered_json::parse(R"({
            "type": "object",
            "required": ["nodes"],
            "properties": {
                "nodes": {"type": "array", "description": "The coordinator first, then workers by name.", "items": {
                    "type": "object",
                    "required": ["id", "name", "address", "state", "local", "lemonade_version",
                                 "seconds_since_heartbeat", "status"],
                    "properties": {
                        "id": {"type": "string", "description": "Node id; `local` for the coordinator."},
                        "name": {"type": "string", "description": "Node name from `--name` or the hostname."},
                        "address": {"type": "string", "description": "The coordinator's bind address, or the address a worker enrolled from."},
                        "state": {"enum": ["online", "offline"], "description": "Whether the node polled within the lease."},
                        "local": {"type": "boolean", "description": "True for the coordinator itself."},
                        "lemonade_version": {"type": "string", "description": "Lemonade version the node runs."},
                        "seconds_since_heartbeat": {"type": "integer", "description": "Seconds since the node last polled; 0 for the coordinator."},
                        "status": {"type": "object", "description": "Status the node last reported, as sent."}
                    }
                }}
            }
        })");
        s.responses = {response};

        RouteExample example;
        example.format = ResponseFormat::Json;
        example.args = json::object();
        s.examples = {example};
        return s;
    }

    void handle(RouteRequest&, httplib::Response& res) override {
        cluster::NodeRegistry& registry = *ctx_.node_registry;
        registry.expire();
        const auto now = std::chrono::steady_clock::now();

        json nodes = json::array();
        for (const auto& node : registry.list()) {
            const long long seconds = node.local
                ? 0
                : std::chrono::duration_cast<std::chrono::seconds>(now - node.last_seen).count();
            nodes.push_back({
                {"id", node.id},
                {"name", node.name},
                {"address", node.address},
                {"state", cluster::to_string(node.state)},
                {"local", node.local},
                {"lemonade_version", node.lemonade_version},
                {"seconds_since_heartbeat", seconds},
                {"status", node.status.is_null() ? json::object() : node.status},
            });
        }
        res.set_content(json{{"nodes", nodes}}.dump(), "application/json");
    }
};

} // namespace

std::unique_ptr<ApiRoute> make_cluster_nodes_route(ServerContext& ctx) {
    return std::make_unique<ClusterNodesRoute>(ctx);
}

} // namespace lemon
