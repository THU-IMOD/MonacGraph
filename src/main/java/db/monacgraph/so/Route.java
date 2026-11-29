package db.monacgraph.so;

import org.apache.tinkerpop.gremlin.structure.Direction;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.Vertex;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Set;

// 一条路径：顶点序列 + 边序列 + 代价，同时提供带禁集与跳数预算的最短路搜索。
// ShortestPath 与 KShortest 共用，保证两边行为一致。
final class Route implements Comparable<Route> {
    final List<Vertex> vertices;
    final List<Edge> edges;
    final double cost;

    // 构造即冻结：所有构造点共用这一处拷贝，避免出现「有的 Route 可变、有的不可变」。
    private Route(List<Vertex> vertices, List<Edge> edges, double cost) {
        this.vertices = List.copyOf(vertices);
        this.edges = List.copyOf(edges);
        this.cost = cost;
    }

    /** s == t 时退化成单点路径。 */
    static Route single(Vertex v) {
        return new Route(List.of(v), List.of(), 0.0);
    }

    /**
     * 由顶点、边序列构造一条路径，用于 Yen 拼接 root + tail。
     * 列表在构造器里统一拷贝：调用方之后改写自己的 List 不会污染已结算路径。
     */
    static Route of(List<Vertex> vertices, List<Edge> edges, double cost) {
        if (vertices.size() != edges.size() + 1) {
            throw new IllegalArgumentException("path needs vertices == edges + 1, got "
                    + vertices.size() + " vertices / " + edges.size() + " edges");
        }
        return new Route(vertices, edges, cost);
    }

    /** 缺省权重 1.0；与 {@link Search} 内部保持一致。 */
    static double weight(Map<Edge, Double> costs, Edge e) {
        Double c = (costs == null) ? null : costs.get(e);
        return c == null ? 1.0 : c;
    }

    /**
     * 顶点序列签名，形如 {@code "1>2>4>"}。
     * 简单路径与顶点序列一一对应，所以它同时可做去重键和排序 tie-break。
     */
    String signature() {
        StringBuilder sb = new StringBuilder();
        for (Vertex v : vertices) {
            sb.append(v.id()).append('>');
        }
        return sb.toString();
    }

    /**
     * 代价 -> 顶点序列。不要加序号兜底：等代价的两条不同路径必须排在
     * 不同位置，而完全相同的路径必须比较为 0，否则候选池去重会失效。
     */
    @Override
    public int compareTo(Route o) {
        int c = Double.compare(cost, o.cost);
        return c != 0 ? c : signature().compareTo(o.signature());
    }

    // 求 s -> t 的最短路。budget 为 Integer.MAX_VALUE 表示不限跳数。
    // 不可达返回 null。调用方应保证 s != t，且 bannedV 不含 s。
    static Route shortest(Vertex s, Vertex t, Map<Edge, Double> costs,
                          Set<Vertex> bannedV, Set<Edge> bannedE, int budget) {
        return new Search(costs).run(s, t, bannedV, bannedE, budget);
    }

    /** Long / Integer 按数值比，其它类型退回 hashCode（仅用于固定顺序）。 */
    private static int compareIds(Object a, Object b) {
        if (a instanceof Long && b instanceof Long) {
            return Long.compare((Long) a, (Long) b);
        }
        if (a instanceof Integer && b instanceof Integer) {
            return Integer.compare((Integer) a, (Integer) b);
        }
        return Integer.compare(a.hashCode(), b.hashCode());
    }

    private static final class Search {
        private final Map<Edge, Double> costs;
        private long seq;

        Search(Map<Edge, Double> costs) {
            this.costs = (costs == null) ? Collections.emptyMap() : costs;
        }

        Route run(Vertex s, Vertex t, Set<Vertex> bannedV, Set<Edge> bannedE, int budget) {
            return budget == Integer.MAX_VALUE
                    ? dijkstra(s, t, bannedV, bannedE)
                    : layered(s, t, bannedV, bannedE, budget);
        }

        private double w(Edge e) {
            return Route.weight(costs, e);
        }

        // ---------- 不限跳数：边驱动 Dijkstra ----------
        private static final class Hop implements Comparable<Hop> {
            final double cost;
            final Vertex from;
            final Vertex to;
            final Edge edge;
            final long seq;

            Hop(double cost, Vertex from, Vertex to, Edge edge, long seq) {
                this.cost = cost;
                this.from = from;
                this.to = to;
                this.edge = edge;
                this.seq = seq;
            }

            /** 代价 -> 目标 id -> 入堆序号，保证等代价时结果可复现。 */
            @Override
            public int compareTo(Hop o) {
                int c = Double.compare(cost, o.cost);
                if (c != 0) {
                    return c;
                }
                c = compareIds(to.id(), o.to.id());
                return c != 0 ? c : Long.compare(seq, o.seq);
            }
        }

        private Route dijkstra(Vertex s, Vertex t, Set<Vertex> bannedV, Set<Edge> bannedE) {
            Map<Object, Double> dist = new HashMap<>();
            Map<Object, Edge> predEdge = new HashMap<>();
            Map<Object, Vertex> predFrom = new HashMap<>();
            dist.put(s.id(), 0.0);
            PriorityQueue<Hop> pq = new PriorityQueue<>();
            push(pq, s, 0.0, bannedV, bannedE);

            while (!pq.isEmpty()) {
                Hop h = pq.poll();
                if (dist.containsKey(h.to.id())) {
                    continue;
                }
                dist.put(h.to.id(), h.cost);
                predEdge.put(h.to.id(), h.edge);
                predFrom.put(h.to.id(), h.from);
                if (h.to.id().equals(t.id())) {
                    return buildBack(t, s, predEdge, predFrom, h.cost);
                }
                push(pq, h.to, h.cost, bannedV, bannedE);
            }
            return null;
        }

        private void push(PriorityQueue<Hop> pq, Vertex v, double base,
                          Set<Vertex> bannedV, Set<Edge> bannedE) {
            Iterator<Edge> it = v.edges(Direction.OUT);
            while (it.hasNext()) {
                Edge e = it.next();
                if (bannedE.contains(e) || bannedV.contains(e.inVertex())) {
                    continue;
                }
                pq.add(new Hop(base + w(e), v, e.inVertex(), e, seq++));
            }
        }

        private Route buildBack(Vertex t, Vertex s, Map<Object, Edge> predEdge,
                                Map<Object, Vertex> predFrom, double cost) {
            LinkedList<Vertex> vs = new LinkedList<>();
            LinkedList<Edge> es = new LinkedList<>();
            Vertex cur = t;
            vs.addFirst(cur);
            while (!cur.id().equals(s.id())) {
                es.addFirst(predEdge.get(cur.id()));
                cur = predFrom.get(cur.id());
                vs.addFirst(cur);
            }
            return new Route(vs, es, cost);
        }

        // ---------- 有限跳数：分层 DP ----------
        // 单标签不够：便宜但跳数多的路线会挡住合法但更贵的短路，
        // 所以按 dist[hop][vertex] 逐层推进。
        private Route layered(Vertex s, Vertex t, Set<Vertex> bannedV, Set<Edge> bannedE, int L) {
            Map<Object, Double> cur = new HashMap<>();
            Map<Object, Vertex> at = new HashMap<>();
            cur.put(s.id(), 0.0);
            at.put(s.id(), s);

            List<Map<Object, Vertex>> fromLayers = new ArrayList<>();
            List<Map<Object, Edge>> edgeLayers = new ArrayList<>();
            double best = Double.POSITIVE_INFINITY;
            int bestHop = -1;

            for (int h = 1; h <= L && !cur.isEmpty(); h++) {
                Map<Object, Double> next = new HashMap<>();
                Map<Object, Vertex> from = new HashMap<>();
                Map<Object, Edge> via = new HashMap<>();

                List<Object> keys = new ArrayList<>(cur.keySet());
                keys.sort(Route::compareIds);
                for (Object k : keys) {
                    Vertex v = at.get(k);
                    double base = cur.get(k);
                    Iterator<Edge> it = v.edges(Direction.OUT);
                    while (it.hasNext()) {
                        Edge e = it.next();
                        if (bannedE.contains(e) || bannedV.contains(e.inVertex())) {
                            continue;
                        }
                        Vertex to = e.inVertex();
                        double nd = base + w(e);
                        Double old = next.get(to.id());
                        if (old == null || nd < old) {
                            next.put(to.id(), nd);
                            from.put(to.id(), v);
                            via.put(to.id(), e);
                            at.put(to.id(), to);
                        }
                    }
                }

                Double dt = next.get(t.id());
                if (dt != null && dt < best) {
                    best = dt;
                    bestHop = h;
                }
                fromLayers.add(from);
                edgeLayers.add(via);
                cur = next;
            }
            if (bestHop < 0) { return null; }

            LinkedList<Vertex> vs = new LinkedList<>();
            LinkedList<Edge> es = new LinkedList<>();
            Vertex c = t;
            vs.addFirst(c);
            for (int h = bestHop; h >= 1; h--) {
                es.addFirst(edgeLayers.get(h - 1).get(c.id()));
                c = fromLayers.get(h - 1).get(c.id());
                vs.addFirst(c);
            }
            return new Route(vs, es, best);
        }
    }
}
