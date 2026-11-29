package db.monacgraph.so;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.Vertex;

import db.monacgraph.serialize.ResultSubgraph;
import db.monacgraph.serialize.VsetResultSerializer;

// 按代价升序的 k 条无环 OUT 路径。等价路径按顶点序列 tie-break，结果可复现。
// 用 Yen：每次拿最后一条已结算路径逐位"撬开"，禁止前缀顶点与已用边后重算尾部。
public final class KShortestQueryBuilder {
    private final GraphTraversalSource g;
    private final Object sourceId;
    private final Object targetId;
    private int k = 1;
    private Map<Edge, Double> costs = Collections.emptyMap();
    private int maxLength = Integer.MAX_VALUE;

    // 结算结果，按代价升序；空表示不可达。
    private List<Route> determined = List.of();

    public KShortestQueryBuilder(GraphTraversalSource g, Object sourceId, Object targetId) {
        this.g = g;
        this.sourceId = sourceId;
        this.targetId = targetId;
    }

    public KShortestQueryBuilder k(int i) {
        if (i < 1) {
            throw new IllegalArgumentException("k must be positive, got " + i);
        }
        this.k = i;
        return this;
    }

    public KShortestQueryBuilder cost(Map<Edge, Double> edgeCosts) {
        this.costs = (edgeCosts == null) ? Collections.emptyMap() : edgeCosts;
        return this;
    }

    public KShortestQueryBuilder maxLength(int l) {
        this.maxLength = l;
        return this;
    }

    // 所有 k 条路径的顶点并集。
    public Set<Vertex> execute() {
        search();
        Set<Vertex> union = new LinkedHashSet<>();
        for (Route r : determined) {
            union.addAll(r.vertices);
        }
        return union;
    }

    // 每条路径单独一块，前端下拉切换，不会把 k 条路径画成一张网。
    public Map<String, Object> executeForWeb() {
        search();
        List<ResultSubgraph> pieces = new ArrayList<>(determined.size());
        for (Route r : determined) {
            pieces.add(ResultSubgraph.of(r.vertices, r.edges));
        }
        return VsetResultSerializer.serializeSubgraphs(pieces);
    }

    private void search() {
        Vertex s = g.V(sourceId).next();
        Vertex t = g.V(targetId).next();
        if (s.id().equals(t.id())) {
            determined = List.of(Route.single(s));
            return;
        }
        // 不限步数 / 限步数走同一个 Yen；差别只有 spur 处传下去的 budget，
        // 由 Route.shortest 内部自动选边驱动 Dijkstra 还是分层 DP。
        yen(s, t);
    }

    private double weight(Edge e) {
        return Route.weight(costs, e);
    }

    // Yen 内核。候选池按 (代价, 顶点序列) 排序，同一个 TreeSet 自带去重。
    private void yen(Vertex s, Vertex t) {
        determined = new ArrayList<>();
        Route first = Route.shortest(s, t, costs,
                Collections.emptySet(), Collections.emptySet(), maxLength);
        if (first == null) {
            return;
        }
        determined.add(first);

        // 已结算路径的签名，防止 j=0 处把 prev 自己重新算出来。
        Set<String> known = new HashSet<>();
        known.add(first.signature());

        TreeSet<Route> candidates = new TreeSet<>();

        while (determined.size() < k) {
            Route prev = determined.get(determined.size() - 1);
            List<Vertex> pv = prev.vertices;
            List<Edge> pe = prev.edges;
            double rootCost = 0.0;

            // 只在 j 循环里"产"候选，结算放到 j 循环之后，保证先算全再取最小的。
            for (int j = 0; j < pv.size() - 1; ++j) {
                Vertex spur = pv.get(j);

                // 前缀顶点禁用；spur 自己不能禁，否则尾部搜不出来。
                Set<Vertex> bannedV = new HashSet<>(pv.subList(0, j));

                // A 中与 prev 共享 P[0..j] 的路径，在 j 处用过的边全禁（含 prev 自己）。
                Set<Edge> bannedE = new HashSet<>();
                for (Route q : determined) {
                    if (q.vertices.size() > j + 1 && prefixEquals(q.vertices, pv, j)) {
                        bannedE.add(q.edges.get(j));
                    }
                }

                // 尾部最多还能走 maxLength - j 跳。
                // 注意不能直接写 maxLength - j：不限步数时它会让 budget 变成
                // MAX_VALUE - j（!= MAX_VALUE），Route 就会误走分层 DP，
                // 而分层 DP 会一路跑满 L 层。
                int budget = (maxLength == Integer.MAX_VALUE)
                        ? Integer.MAX_VALUE
                        : maxLength - j;
                Route tail = (budget < 0)
                        ? null
                        : Route.shortest(spur, t, costs, bannedV, bannedE, budget);

                if (tail != null) {
                    List<Vertex> vs = new ArrayList<>(pv.subList(0, j));
                    vs.addAll(tail.vertices);
                    List<Edge> es = new ArrayList<>(pe.subList(0, j));
                    es.addAll(tail.edges);
                    Route cand = Route.of(vs, es, rootCost + tail.cost);
                    if (!known.contains(cand.signature())) {
                        candidates.add(cand);
                    }
                }
                rootCost += weight(pe.get(j));
            }

            if (candidates.isEmpty()) {
                break;
            }
            Route next = candidates.pollFirst();
            determined.add(next);
            known.add(next.signature());
        }
    }

    // a、b 在 [0, j] 上顶点序列是否一致。调用方保证两边长度都大于 j + 1。
    private static boolean prefixEquals(List<Vertex> a, List<Vertex> b, int j) {
        for (int i = 0; i <= j; i++) {
            if (!a.get(i).id().equals(b.get(i).id())) {
                return false;
            }
        }
        return true;
    }
}
