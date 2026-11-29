package db.monacgraph.so;

import org.apache.tinkerpop.gremlin.structure.Direction;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * KShortest 回归测试。
 *
 * <p>真值一律由测试内的 DFS 穷举算出（{@link #allSimplePaths}），与被测实现完全独立。</p>
 *
 * <p><b>断言口径</b>：k 短路问题保证的是「前 k 小的<em>代价</em>」，等代价的多条路径之间
 * 选谁、谁在前属于实现自由（Yen 中是「候选池排序 + 先结算者先输出」），因此：
 * <ul>
 *   <li>代价序列必须逐项精确、单调不减；</li>
 *   <li>每条结果必须是一条真正的简单路径、且整体无重复；</li>
 *   <li>只有在代价唯一的位置才断言具体顶点序列；</li>
 *   <li>同一查询重复执行结果完全一致（可复现）。</li>
 * </ul></p>
 */
class KShortestQueryBuilderTest {

    private static final double EPS = 1e-9;
    private static final int NO_LIMIT = Integer.MAX_VALUE;

    // ------------------------------------------------------------------
    // 图构造
    // ------------------------------------------------------------------

    private static final class Fixture implements AutoCloseable {
        final TinkerGraph graph = TinkerGraph.open();
        final Map<Object, Vertex> v = new HashMap<>();
        final Map<Edge, Double> costs = new HashMap<>();
        final Map<String, Double> weight = new HashMap<>();
        final SecondOrderTraversalSource g;

        Fixture(int n) {
            for (int i = 1; i <= n; i++) {
                v.put(i, graph.addVertex(T.id, i));
            }
            g = graph.traversal(SecondOrderTraversalSource.class);
        }

        /** 加一条有向边；w == 1.0 时不写进成本表，走 Route 的缺省权重。 */
        Fixture link(int from, int to, double w) {
            Edge e = v.get(from).addEdge("e", v.get(to));
            if (w != 1.0) {
                costs.put(e, w);
            }
            weight.put(from + "->" + to, w);
            return this;
        }

        Fixture link(int from, int to) {
            return link(from, to, 1.0);
        }

        @Override
        public void close() {
            graph.close();
        }
    }

    // ------------------------------------------------------------------
    // 结果提取
    // ------------------------------------------------------------------

    private static Set<Object> ids(Set<Vertex> vs) {
        return vs.stream().map(Vertex::id).collect(Collectors.toCollection(LinkedHashSet::new));
    }

    /** 从 executeForWeb 里按块取出每条路径的顶点 id 序列。 */
    @SuppressWarnings("unchecked")
    private static List<List<Object>> pathsOf(Map<String, Object> web) {
        assertEquals("VsetResult", web.get("type"));
        List<Map<String, Object>> subsets = (List<Map<String, Object>>) web.get("subsets");
        assertEquals(subsets.size(), web.get("totalCount"));
        List<List<Object>> out = new ArrayList<>();
        for (Map<String, Object> subset : subsets) {
            List<Map<String, Object>> vs = (List<Map<String, Object>>) subset.get("vertices");
            List<Object> path = new ArrayList<>();
            for (Map<String, Object> v : vs) {
                path.add(v.get("id"));
            }
            out.add(path);
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    private static int countEdges(Map<String, Object> web) {
        int n = 0;
        for (Map<String, Object> subset : (List<Map<String, Object>>) web.get("subsets")) {
            n += ((List<Map<String, Object>>) subset.get("edges")).size();
        }
        return n;
    }

    private static List<Object> path(Object... ids) {
        List<Object> p = new ArrayList<>();
        for (Object id : ids) {
            p.add(id);
        }
        return p;
    }

    private static double costOf(List<Object> pathIds, Map<String, Double> weight) {
        double sum = 0.0;
        for (int i = 0; i + 1 < pathIds.size(); i++) {
            Double w = weight.get(pathIds.get(i) + "->" + pathIds.get(i + 1));
            if (w == null) {
                return Double.NaN; // 相邻两点之间没有边
            }
            sum += w;
        }
        return sum;
    }

    private static List<Double> costsOf(List<List<Object>> paths, Fixture f) {
        List<Double> out = new ArrayList<>();
        for (List<Object> p : paths) {
            out.add(costOf(p, f.weight));
        }
        return out;
    }

    // ------------------------------------------------------------------
    // DFS 穷举（真值）
    // ------------------------------------------------------------------

    private static final class Found {
        final List<Object> path;
        final double cost;

        Found(List<Object> path, double cost) {
            this.path = path;
            this.cost = cost;
        }
    }

    private static String signature(List<Object> ids) {
        StringBuilder sb = new StringBuilder();
        for (Object id : ids) {
            sb.append(id).append('>');
        }
        return sb.toString();
    }

    /** 所有简单路径，按 (代价, 顶点序列) 升序。 */
    private static List<Found> allSimplePaths(Vertex s, Vertex t, Map<Edge, Double> costs, int maxHops) {
        List<Found> out = new ArrayList<>();
        dfs(s, t, costs, maxHops, 0.0,
                new ArrayList<>(List.of(s.id())), new HashSet<>(Set.of(s.id())), out);
        out.sort(Comparator.comparingDouble((Found f) -> f.cost)
                .thenComparing(f -> signature(f.path)));
        return out;
    }

    private static void dfs(Vertex cur, Vertex t, Map<Edge, Double> costs, int maxHops, double cost,
                            List<Object> path, Set<Object> onPath, List<Found> out) {
        if (cur.id().equals(t.id())) {
            out.add(new Found(List.copyOf(path), cost));
            return;
        }
        if (path.size() - 1 >= maxHops) {
            return;
        }
        Iterator<Edge> it = cur.edges(Direction.OUT);
        while (it.hasNext()) {
            Edge e = it.next();
            Vertex next = e.inVertex();
            if (!onPath.add(next.id())) {
                continue; // 简单路径：不重复经过顶点
            }
            path.add(next.id());
            dfs(next, t, costs, maxHops, cost + costs.getOrDefault(e, 1.0), path, onPath, out);
            path.remove(path.size() - 1);
            onPath.remove(next.id());
        }
    }

    /** 前 k 小的代价序列（含重复），k 短路问题的定义性断言。 */
    private static List<Double> expectedCosts(Fixture f, int s, int t, int k, int maxHops) {
        List<Found> all = allSimplePaths(f.v.get(s), f.v.get(t), f.costs, maxHops);
        List<Double> out = new ArrayList<>();
        for (Found found : all.subList(0, Math.min(k, all.size()))) {
            out.add(found.cost);
        }
        return out;
    }

    /** 全部简单路径（用于校验「返回的确实是一条真路径」）。 */
    private static Set<List<Object>> allPathsSet(Fixture f, int s, int t, int maxHops) {
        return allSimplePaths(f.v.get(s), f.v.get(t), f.costs, maxHops)
                .stream().map(found -> found.path).collect(Collectors.toSet());
    }

    private static void assertNonDecreasing(List<Double> costs) {
        for (int i = 1; i < costs.size(); i++) {
            assertTrue(costs.get(i) >= costs.get(i - 1) - EPS, "代价没有单调不减: " + costs);
        }
    }

    /** 代价序列精确 + 每条都是真简单路径 + 无重复。 */
    private static void assertKShortest(Fixture f, int s, int t, int k, int maxHops,
                                        List<List<Object>> got) {
        List<Double> costs = costsOf(got, f);
        assertNonDecreasing(costs);
        assertEquals(expectedCosts(f, s, t, k, maxHops), costs, "代价序列");

        assertEquals(got.size(), new HashSet<>(got).size(), "结果里有重复路径: " + got);
        Set<List<Object>> valid = allPathsSet(f, s, t, maxHops);
        for (List<Object> p : got) {
            assertTrue(valid.contains(p), s + "->" + t + " 不是合法简单路径: " + p);
        }
    }

    // ------------------------------------------------------------------
    // 图 1：6 点带环（含 5->1 回边、反向边 3->2），权重不统一
    // ------------------------------------------------------------------

    /**
     * 手算的全部简单路径（1 -> 6）：
     * <pre>
     *   1-2-5-6   = 3
     *   1-3-2-5-6 = 4
     *   1-3-5-6   = 4
     *   1-2-3-5-6 = 5
     *   1-4-5-6   = 6
     * </pre>
     */
    private static Fixture sixVertexCycleGraph() {
        return new Fixture(6)
                .link(1, 2, 1).link(1, 3, 1).link(1, 4, 4)
                .link(2, 3, 1).link(3, 2, 1)
                .link(2, 5, 1).link(3, 5, 2).link(4, 5, 1)
                .link(5, 6, 1)
                .link(5, 1, 1); // 回边：不限跳数时不能死循环，也不能产出非简单路径
    }

    @Test
    void sixVertexHandComputedCosts() {
        try (Fixture f = sixVertexCycleGraph()) {
            Map<String, Object> web = f.g.KShortest(1, 6).k(5).cost(f.costs).executeForWeb();
            List<List<Object>> got = pathsOf(web);

            assertEquals(List.of(3.0, 4.0, 4.0, 5.0, 6.0), costsOf(got, f));
            assertEquals(Set.of(
                    path(1, 2, 5, 6),
                    path(1, 3, 2, 5, 6),
                    path(1, 3, 5, 6),
                    path(1, 2, 3, 5, 6),
                    path(1, 4, 5, 6)), new HashSet<>(got));
            // 3+4+3+4+3 条边
            assertEquals(17, countEdges(web));
        }
    }

    @Test
    void sixVertexMatchesBruteForceForEveryK() {
        try (Fixture f = sixVertexCycleGraph()) {
            for (int k = 1; k <= 6; k++) {
                assertKShortest(f, 1, 6, k, NO_LIMIT,
                        pathsOf(f.g.KShortest(1, 6).k(k).cost(f.costs).executeForWeb()));
            }
            // 只有 5 条简单路径，k=6 也不能凭空多出来
            assertEquals(5, pathsOf(f.g.KShortest(1, 6).k(6).cost(f.costs).executeForWeb()).size());
        }
    }

    @Test
    void sixVertexUniqueCheapest() {
        try (Fixture f = sixVertexCycleGraph()) {
            // 最便宜那条代价 3，唯一，可以精确断言
            assertEquals(List.of(path(1, 2, 5, 6)),
                    pathsOf(f.g.KShortest(1, 6).k(1).cost(f.costs).executeForWeb()));
            assertEquals(Set.of(1, 2, 5, 6), ids(f.g.KShortest(1, 6).k(1).cost(f.costs).execute()));
        }
    }

    @Test
    void sixVertexRespectsHopLimit() {
        try (Fixture f = sixVertexCycleGraph()) {
            // 2 跳以内无解（6 的入边只有 5，1 到 5 没有直达边）
            assertTrue(f.g.KShortest(1, 6).k(5).cost(f.costs).maxLength(2).execute().isEmpty());

            // 3 跳：只剩 1-2-5-6 / 1-3-5-6 / 1-4-5-6，两条 4 跳的被截掉
            List<List<Object>> three = pathsOf(
                    f.g.KShortest(1, 6).k(5).cost(f.costs).maxLength(3).executeForWeb());
            assertKShortest(f, 1, 6, 5, 3, three);
            assertEquals(3, three.size());

            // 4 跳全部放得下
            assertKShortest(f, 1, 6, 5, 4,
                    pathsOf(f.g.KShortest(1, 6).k(5).cost(f.costs).maxLength(4).executeForWeb()));
        }
    }

    /**
     * 不限步数时必须走边驱动 Dijkstra。若 spur 处写成 budget = maxLength - j，
     * budget 会变成 MAX_VALUE - j（!= MAX_VALUE）而误走分层 DP，跑满 L 层。
     */
    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void unboundedAndLargeBudgetAgree() {
        try (Fixture f = sixVertexCycleGraph()) {
            List<List<Object>> unbounded = pathsOf(f.g.KShortest(1, 6).k(5).cost(f.costs).executeForWeb());
            List<List<Object>> large = pathsOf(f.g.KShortest(1, 6).k(5).cost(f.costs).maxLength(5).executeForWeb());
            List<List<Object>> huge = pathsOf(f.g.KShortest(1, 6).k(5).cost(f.costs).maxLength(100).executeForWeb());

            assertEquals(unbounded, large);
            assertEquals(unbounded, huge);
        }
    }

    @Test
    void sixVertexIsRepeatable() {
        try (Fixture f = sixVertexCycleGraph()) {
            List<List<Object>> first = pathsOf(f.g.KShortest(1, 6).k(5).cost(f.costs).executeForWeb());
            for (int i = 0; i < 4; i++) {
                assertEquals(first, pathsOf(f.g.KShortest(1, 6).k(5).cost(f.costs).executeForWeb()),
                        "第 " + i + " 次重跑结果不同");
            }
        }
    }

    @Test
    void returnedPathsAreSimpleAndConsistent() {
        try (Fixture f = sixVertexCycleGraph()) {
            Map<String, Object> web = f.g.KShortest(1, 6).k(5).cost(f.costs).executeForWeb();

            for (List<Object> p : pathsOf(web)) {
                // 简单路径：无重复顶点
                assertEquals(p.size(), new HashSet<>(p).size(), "路径里有环: " + p);
                assertEquals(1, p.get(0));
                assertEquals(6, p.get(p.size() - 1));
                // 相邻两点之间确实有边
                for (int i = 0; i + 1 < p.size(); i++) {
                    assertTrue(f.weight.containsKey(p.get(i) + "->" + p.get(i + 1)),
                            "缺边 " + p.get(i) + "->" + p.get(i + 1) + " in " + p);
                }
            }
        }
    }

    // ------------------------------------------------------------------
    // 图 2：7 点 9 边、全 1 权重（大量等代价路径，最容易暴露漏解/重解）
    // ------------------------------------------------------------------

    private static Fixture sevenVertexUnitGraph() {
        return new Fixture(7) // 7 号点孤立
                .link(1, 2).link(1, 3)
                .link(2, 3).link(2, 4).link(2, 5)
                .link(3, 4).link(3, 6)
                .link(4, 6).link(5, 6);
    }

    @Test
    void sevenVertexUnitGraphMatchesBruteForce() {
        try (Fixture f = sevenVertexUnitGraph()) {
            for (int k = 1; k <= 8; k++) {
                assertKShortest(f, 1, 6, k, NO_LIMIT,
                        pathsOf(f.g.KShortest(1, 6).k(k).executeForWeb()));
            }
            // 1-3-6 (2)；1-2-3-6 / 1-2-4-6 / 1-2-5-6 / 1-3-4-6 (3)；1-2-3-4-6 (4)
            assertEquals(6, pathsOf(f.g.KShortest(1, 6).k(8).executeForWeb()).size());
            assertEquals(List.of(2.0, 3.0, 3.0, 3.0, 3.0, 4.0),
                    costsOf(pathsOf(f.g.KShortest(1, 6).k(8).executeForWeb()), f));
        }
    }

    // ------------------------------------------------------------------
    // 等代价时的取舍必须稳定（不能依赖 HashMap 迭代顺序）
    // ------------------------------------------------------------------

    private static Fixture diamond() {
        return new Fixture(4)
                .link(1, 2).link(1, 3)
                .link(2, 4).link(3, 4);
    }

    @Test
    void equalCostTieBreakIsStable() {
        try (Fixture f = diamond()) {
            List<List<Object>> first = pathsOf(f.g.KShortest(1, 4).k(2).executeForWeb());
            // 两条都必须是 1-2-4 / 1-3-4 中的一条，顺序任意但不能变
            assertEquals(Set.of(path(1, 2, 4), path(1, 3, 4)), new HashSet<>(first));
            for (int i = 0; i < 5; i++) {
                assertEquals(first, pathsOf(f.g.KShortest(1, 4).k(2).executeForWeb()), "run #" + i);
            }
        }
    }

    // ------------------------------------------------------------------
    // 跳数截断 / k 超过路径数 / 并集
    // ------------------------------------------------------------------

    private static Fixture hopGraph() {
        // 6 号点孤立，用来测不可达
        return new Fixture(6)
                .link(1, 2).link(2, 5)
                .link(1, 5, 2)          // 与 1-2-5 同价（2），专门压 tie-break
                .link(1, 3).link(3, 4).link(4, 5);
    }

    @Test
    void hopLimitTruncates() {
        try (Fixture f = hopGraph()) {
            // 1 跳：只有直达边，唯一，可精确断言
            assertEquals(List.of(path(1, 5)),
                    pathsOf(f.g.KShortest(1, 5).k(3).maxLength(1).executeForWeb()));

            // 2 跳：1-2-5 与 1-5 同价
            List<List<Object>> two = pathsOf(f.g.KShortest(1, 5).k(3).maxLength(2).executeForWeb());
            assertEquals(List.of(2.0, 2.0), costsOf(two, f));
            assertEquals(Set.of(path(1, 2, 5), path(1, 5)), new HashSet<>(two));

            // 3 跳：加上 1-3-4-5（代价 3）
            List<List<Object>> three = pathsOf(f.g.KShortest(1, 5).k(3).maxLength(3).executeForWeb());
            assertEquals(List.of(2.0, 2.0, 3.0), costsOf(three, f));
            assertEquals(Set.of(path(1, 2, 5), path(1, 5), path(1, 3, 4, 5)), new HashSet<>(three));

            // 不限步数 = 3 跳（最长那条就是 3 跳）
            assertKShortest(f, 1, 5, 3, NO_LIMIT,
                    pathsOf(f.g.KShortest(1, 5).k(3).executeForWeb()));

            assertTrue(f.g.KShortest(1, 5).k(3).maxLength(0).execute().isEmpty());
        }
    }

    @Test
    void kBeyondPathCountReturnsAllWithoutDuplicates() {
        try (Fixture f = hopGraph()) {
            List<List<Object>> got = pathsOf(f.g.KShortest(1, 5).k(10).executeForWeb());
            assertEquals(3, got.size());
            assertEquals(3, new HashSet<>(got).size());
        }
    }

    @Test
    void executeReturnsUnionOfAllPaths() {
        try (Fixture f = hopGraph()) {
            // k=3 = 全部三条路径的并集
            assertEquals(Set.of(1, 2, 3, 4, 5), ids(f.g.KShortest(1, 5).k(3).execute()));
        }
        try (Fixture f = sixVertexCycleGraph()) {
            // k=1 只看最便宜那条（代价 3，唯一）
            assertEquals(Set.of(1, 2, 5, 6), ids(f.g.KShortest(1, 6).k(1).cost(f.costs).execute()));
        }
    }

    // ------------------------------------------------------------------
    // 边界
    // ------------------------------------------------------------------

    @Test
    void sourceEqualsTarget() {
        try (Fixture f = hopGraph()) {
            assertEquals(List.of(path(1)), pathsOf(f.g.KShortest(1, 1).k(3).executeForWeb()));
            assertEquals(Set.of(1), ids(f.g.KShortest(1, 1).k(3).execute()));
        }
    }

    @Test
    void unreachableTargetIsEmpty() {
        try (Fixture f = hopGraph()) {
            assertTrue(f.g.KShortest(1, 6).k(3).execute().isEmpty());
            assertEquals(List.of(), pathsOf(f.g.KShortest(1, 6).k(3).executeForWeb()));
            // 有向图，5 到 1 无路
            assertTrue(f.g.KShortest(5, 1).k(3).execute().isEmpty());
        }
    }

    @Test
    void missingEndpointThrows() {
        try (Fixture f = hopGraph()) {
            assertThrows(NoSuchElementException.class, () -> f.g.KShortest(99, 5).k(3).execute());
            assertThrows(NoSuchElementException.class, () -> f.g.KShortest(1, 99).k(3).execute());
        }
    }

    @Test
    void kMustBePositive() {
        try (Fixture f = hopGraph()) {
            assertThrows(IllegalArgumentException.class, () -> f.g.KShortest(1, 5).k(0));
            assertThrows(IllegalArgumentException.class, () -> f.g.KShortest(1, 5).k(-1));
        }
    }

    @Test
    void defaultKIsSingleCheapestPath() {
        try (Fixture f = sixVertexCycleGraph()) {
            // 默认 k=1，最便宜路径代价 3 且唯一
            assertEquals(List.of(path(1, 2, 5, 6)),
                    pathsOf(f.g.KShortest(1, 6).cost(f.costs).executeForWeb()));
        }
    }
}
