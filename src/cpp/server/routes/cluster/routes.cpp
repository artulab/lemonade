#include "lemon/server/route_registry.h"

namespace lemon {

std::unique_ptr<ApiRoute> make_cluster_nodes_route(ServerContext& ctx);
std::unique_ptr<ApiRoute> make_cluster_token_create_route(ServerContext& ctx);
std::unique_ptr<ApiRoute> make_cluster_token_revoke_route(ServerContext& ctx);
std::unique_ptr<ApiRoute> make_cluster_enroll_route(ServerContext& ctx);
std::unique_ptr<ApiRoute> make_cluster_poll_route(ServerContext& ctx);
std::unique_ptr<ApiRoute> make_cluster_deployments_get_route(ServerContext& ctx);
std::unique_ptr<ApiRoute> make_cluster_deployments_create_route(ServerContext& ctx);
std::unique_ptr<ApiRoute> make_cluster_deployments_delete_route(ServerContext& ctx);

// Registered only in the coordinator role, so a standalone lemond serves none of these.
void register_cluster_routes(RouteRegistry& registry, ServerContext& ctx) {
    registry.add(make_cluster_nodes_route(ctx));
    registry.add(make_cluster_token_create_route(ctx));
    registry.add(make_cluster_token_revoke_route(ctx));
    registry.add(make_cluster_enroll_route(ctx));
    registry.add(make_cluster_poll_route(ctx));
    registry.add(make_cluster_deployments_get_route(ctx));
    registry.add(make_cluster_deployments_create_route(ctx));
    registry.add(make_cluster_deployments_delete_route(ctx));
}

} // namespace lemon
