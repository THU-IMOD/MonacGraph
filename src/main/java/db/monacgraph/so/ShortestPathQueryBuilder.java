package db.monacgraph.so;

import db.monacgraph.serialize.ResultSubgraph;
import db.monacgraph.serialize.VsetResultSerializer;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.Vertex;

import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Cheapest OUT-directed path between two vertices; edge costs default to 1.0.
 *
 * <p>The search itself lives in {@link Route} so that ShortestPath and KShortest
 * share one implementation. This builder only resolves the endpoints, delegates,
 * and shapes the result for the two callers (Gremlin / web).</p>
 */
public final class ShortestPathQueryBuilder {
    private final GraphTraversalSource g;
    private final Object sourceId;
    private final Object targetId;
    private Map<Edge, Double> costs = Collections.emptyMap();
    private int maxLength = Integer.MAX_VALUE;

    /** 搜索结果为单条路径；null 表示不连通。 */
    private Route route;

    public ShortestPathQueryBuilder(GraphTraversalSource g, Object sourceId, Object targetId) {
        this.g = g;
        this.sourceId = sourceId;
        this.targetId = targetId;
    }

    public ShortestPathQueryBuilder cost(Map<Edge, Double> edgeCosts) {
        this.costs = edgeCosts;
        return this;
    }

    public ShortestPathQueryBuilder maxLength(int l) {
        this.maxLength = l;
        return this;
    }

    public Set<Vertex> execute() {
        search();
        return new LinkedHashSet<>(route == null ? List.of() : route.vertices);
    }

    public Map<String, Object> executeForWeb() {
        search();
        if (route == null || route.vertices.isEmpty()) {
            return VsetResultSerializer.serializeSubgraphs(List.of());
        }
        return VsetResultSerializer.serializeSubgraphs(
                List.of(ResultSubgraph.of(route.vertices, route.edges)));
    }

    private void search() {
        Vertex s = g.V(sourceId).next();
        Vertex t = g.V(targetId).next();
        if (s.id().equals(t.id())) {
            route = Route.single(s);
            return;
        }
        // maxLength 为 Integer.MAX_VALUE 时 Route 内部走边驱动 Dijkstra，否则走分层 DP
        route = Route.shortest(s, t, costs,
                Collections.emptySet(), Collections.emptySet(), maxLength);
    }
}
