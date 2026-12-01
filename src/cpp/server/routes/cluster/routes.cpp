#include "lemon/server/route_registry.h"

namespace lemon {

std::unique_ptr<ApiRoute> make_cluster_nodes_route(ServerContext& ctx);

// Registered only in the coordinator role, so a standalone lemond serves none of these.
void register_cluster_routes(RouteRegistry& registry, ServerContext& ctx) {
    registry.add(make_cluster_nodes_route(ctx));
}

} // namespace lemon
