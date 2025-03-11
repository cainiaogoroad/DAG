package opt.Algorithm;

import opt.Common.*;

import java.util.*;
import java.util.concurrent.*;

public class HybridScheduler_v6_2 {

    // 线程池设置为静态成员，避免重复创建
    private static final ExecutorService executor = Executors.newFixedThreadPool(
            Runtime.getRuntime().availableProcessors()
    );

    // 索引优化：使用数组代替Map，通过节点ID的数值索引快速访问
    // 假设节点的uuid可以映射到0-N的整数范围
    private static class FastGraph {
        DAGNode[] nodes;
        int[][] successors;  // [nodeIndex][succIndex] -> 后继节点索引
        int[][] predecessors; // [nodeIndex][predIndex] -> 前驱节点索引
        int[][] edgeCosts;    // [fromIndex][toIndex] -> 边的成本
        int[] inDegrees;      // 入度数组
        int[] costs;          // 节点成本
        int[] resourceTypes;  // 资源类型ID (将字符串映射为整数ID)
        double[] upwardRanks; // 上行等级

        // 映射关系
        Map<String, Integer> uuidToIndex;
        Map<Integer, String> indexToUuid;
        Map<String, Integer> typeToId;
        Map<Integer, String> idToType;

        // 资源可用性时间，按类型
        int[] resourceAvailableTimes;

        public FastGraph(DAGGraph graph) {
            int n = graph.nodes.size();
            nodes = new DAGNode[n];
            uuidToIndex = new HashMap<>(n);
            indexToUuid = new HashMap<>(n);

            // 第一步：建立UUID到索引的映射
            for (int i = 0; i < n; i++) {
                DAGNode node = graph.nodes.get(i);
                uuidToIndex.put(node.uuid, i);
                indexToUuid.put(i, node.uuid);
                nodes[i] = node;
            }

            // 统计资源类型
            Set<String> types = new HashSet<>();
            for (DAGNode node : graph.nodes) {
                types.add(node.typename);
            }

            typeToId = new HashMap<>();
            idToType = new HashMap<>();
            int typeId = 0;
            for (String type : types) {
                typeToId.put(type, typeId);
                idToType.put(typeId, type);
                typeId++;
            }

            resourceAvailableTimes = new int[types.size()];

            // 初始化节点属性
            costs = new int[n];
            resourceTypes = new int[n];
            for (int i = 0; i < n; i++) {
                DAGNode node = nodes[i];
                costs[i] = node.cost;
                resourceTypes[i] = typeToId.get(node.typename);
            }

            // 初始化图的结构
            successors = new int[n][];
            predecessors = new int[n][];
            edgeCosts = new int[n][n];
            inDegrees = new int[n];

            // 临时列表统计每个节点的前驱和后继数量
            List<Integer>[] succList = new List[n];
            List<Integer>[] predList = new List[n];
            for (int i = 0; i < n; i++) {
                succList[i] = new ArrayList<>();
                predList[i] = new ArrayList<>();
            }

            // 处理边
            for (DAGEdge edge : graph.edges) {
                int fromIdx = uuidToIndex.get(edge.from);
                int toIdx = uuidToIndex.get(edge.to);

                succList[fromIdx].add(toIdx);
                predList[toIdx].add(fromIdx);
                edgeCosts[fromIdx][toIdx] = edge.cost;
                inDegrees[toIdx]++;
            }

            // 转换为固定长度数组，减少内存分配
            for (int i = 0; i < n; i++) {
                successors[i] = succList[i].stream().mapToInt(Integer::intValue).toArray();
                predecessors[i] = predList[i].stream().mapToInt(Integer::intValue).toArray();
            }

            // 计算上行等级
            upwardRanks = new double[n];
            Arrays.fill(upwardRanks, -1); // -1表示尚未计算
            for (int i = 0; i < n; i++) {
                computeUpwardRank(i);
            }
        }

        private double computeUpwardRank(int nodeIdx) {
            if (upwardRanks[nodeIdx] >= 0) {
                return upwardRanks[nodeIdx];
            }

            double maxSuccRank = 0;
            for (int succIdx : successors[nodeIdx]) {
                double succRank = computeUpwardRank(succIdx);
                double rank = edgeCosts[nodeIdx][succIdx] + succRank;
                if (rank > maxSuccRank) {
                    maxSuccRank = rank;
                }
            }

            double nodeRank = costs[nodeIdx] + maxSuccRank;
            upwardRanks[nodeIdx] = nodeRank;
            return nodeRank;
        }
    }

    // 调度状态，使用数组避免HashMap操作
    private static class ScheduleState {
        int[] startTimes;
        int[] finishTimes;
        int[] resourceAvailableTimes;
        boolean[] scheduled;
        int[] inDegrees;
        FastGraph graph;

        // 创建初始状态
        public ScheduleState(FastGraph graph) {
            int n = graph.nodes.length;
            this.graph = graph;

            startTimes = new int[n];
            finishTimes = new int[n];
            scheduled = new boolean[n];
            inDegrees = Arrays.copyOf(graph.inDegrees, n);
            resourceAvailableTimes = new int[graph.typeToId.size()]; // 每种资源类型的可用时间
        }

        // 创建当前状态的快照，用于模拟
        public ScheduleState(ScheduleState other) {
            graph = other.graph;
            startTimes = Arrays.copyOf(other.startTimes, other.startTimes.length);
            finishTimes = Arrays.copyOf(other.finishTimes, other.finishTimes.length);
            resourceAvailableTimes = Arrays.copyOf(other.resourceAvailableTimes, other.resourceAvailableTimes.length);
            scheduled = Arrays.copyOf(other.scheduled, other.scheduled.length);
            inDegrees = Arrays.copyOf(other.inDegrees, other.inDegrees.length);
        }

        // 计算节点最早开始时间
        public int computeEarliestStartTime(int nodeIdx) {
            int earliestStart = 0;

            // 检查前驱节点的完成时间
            for (int predIdx : graph.predecessors[nodeIdx]) {
                int predFinish = finishTimes[predIdx];
                int edgeCost = graph.edgeCosts[predIdx][nodeIdx];
                int arrivalTime = predFinish + edgeCost;
                if (arrivalTime > earliestStart) {
                    earliestStart = arrivalTime;
                }
            }

            // 考虑资源约束 - 确保同一类型的资源在同一时间只能被一个任务使用
            int resourceType = graph.resourceTypes[nodeIdx];
            int resourceAvailableTime = resourceAvailableTimes[resourceType];

            if (graph.costs[nodeIdx] == 0) {
                return earliestStart; // 零成本节点不占用资源
            } else {
                return Math.max(earliestStart, resourceAvailableTime);
            }
        }

        // 调度一个节点
        public void scheduleNode(int nodeIdx, int startTime) {
            int cost = graph.costs[nodeIdx];
            int finishTime = startTime + cost;
            int resourceType = graph.resourceTypes[nodeIdx];

            startTimes[nodeIdx] = startTime;
            finishTimes[nodeIdx] = finishTime;

            // 更新资源的可用时间 - 确保资源约束
            if (cost > 0) { // 只有非零成本节点才会占用资源
                resourceAvailableTimes[resourceType] = finishTime;
            }

            scheduled[nodeIdx] = true;

            // 更新后继节点的入度
            for (int succIdx : graph.successors[nodeIdx]) {
                inDegrees[succIdx]--;
            }
        }

        // 获取当前makespan
        public int getMakespan() {
            int makespan = 0;
            for (int finish : finishTimes) {
                if (finish > makespan) {
                    makespan = finish;
                }
            }
            return makespan;
        }

        // 获取可调度的零成本节点
        public List<Integer> getReadyZeroCostNodes() {
            List<Integer> result = new ArrayList<>();
            for (int i = 0; i < scheduled.length; i++) {
                if (!scheduled[i] && inDegrees[i] == 0 && graph.costs[i] == 0) {
                    result.add(i);
                }
            }
            return result;
        }

        // 获取可调度的普通节点
        public List<Integer> getReadyNormalNodes() {
            List<Integer> result = new ArrayList<>();
            for (int i = 0; i < scheduled.length; i++) {
                if (!scheduled[i] && inDegrees[i] == 0 && graph.costs[i] > 0) {
                    result.add(i);
                }
            }
            return result;
        }

        // 判断是否全部调度完成
        public boolean isCompleted() {
            for (boolean s : scheduled) {
                if (!s) return false;
            }
            return true;
        }
    }

    // 用于模拟调度的贪心算法
    private static int simulateGreedySchedule(ScheduleState state) {
        // 继续调度直到所有节点都被调度
        while (!state.isCompleted()) {
            // 处理零成本节点
            List<Integer> zeroCostNodes = state.getReadyZeroCostNodes();
            for (int nodeIdx : zeroCostNodes) {
                int startTime = state.computeEarliestStartTime(nodeIdx);
                state.scheduleNode(nodeIdx, startTime);
            }

            if (state.isCompleted()) break;

            // 处理有成本的节点
            List<Integer> readyNodes = state.getReadyNormalNodes();
            if (readyNodes.isEmpty()) break; // 没有可调度的节点但仍有未调度节点，可能是循环依赖

            // 计算所有就绪节点的最早开始和完成时间
            int[] earliestStartTimes = new int[readyNodes.size()];
            int[] earliestFinishTimes = new int[readyNodes.size()];

            for (int i = 0; i < readyNodes.size(); i++) {
                int nodeIdx = readyNodes.get(i);
                int est = state.computeEarliestStartTime(nodeIdx);
                int eft = est + state.graph.costs[nodeIdx];
                earliestStartTimes[i] = est;
                earliestFinishTimes[i] = eft;
            }

            // 选择具有最高优先级的节点
            double maxPriority = Double.NEGATIVE_INFINITY;
            int bestNodeIdx = -1;
            int bestNodePosition = -1;

            for (int i = 0; i < readyNodes.size(); i++) {
                int nodeIdx = readyNodes.get(i);
                double rank = state.graph.upwardRanks[nodeIdx];
                // 使用 (upwardRank - EFT) 作为优先级指标
                double priority = rank - earliestFinishTimes[i];
                if (priority > maxPriority) {
                    maxPriority = priority;
                    bestNodeIdx = nodeIdx;
                    bestNodePosition = i;
                }
            }

            if (bestNodeIdx != -1) {
                // 调度选中的节点
                state.scheduleNode(bestNodeIdx, earliestStartTimes[bestNodePosition]);
            }
        }

        // 返回makespan（所有节点的最大完成时间）
        return state.getMakespan();
    }

    public static List<ScheduleResult> scheduleDAG(DAGGraph graph) {
        // 创建优化的图表示
        FastGraph fastGraph = new FastGraph(graph);
        ScheduleState state = new ScheduleState(fastGraph);

        // 用于调试的进度跟踪
        int totalNodes = fastGraph.nodes.length;
        int scheduledCount = 0;
        int lastReportedMilestone = 0;

        // 记录开始时间
        long startTimeAlgo = System.currentTimeMillis();

        // 主调度循环
        while (!state.isCompleted()) {
            // 处理零成本节点
            List<Integer> zeroCostNodes = state.getReadyZeroCostNodes();
            for (int nodeIdx : zeroCostNodes) {
                int startTime = state.computeEarliestStartTime(nodeIdx);
                state.scheduleNode(nodeIdx, startTime);
                scheduledCount++;
            }

            if (state.isCompleted()) break;

            // 处理普通节点
            List<Integer> readyNodes = state.getReadyNormalNodes();
            if (readyNodes.isEmpty()) continue;

            // 计算最早启动和完成时间
            Map<Integer, Integer> earliestStartTimes = new HashMap<>();
            Map<Integer, Integer> earliestFinishTimes = new HashMap<>();

            for (int nodeIdx : readyNodes) {
                int est = state.computeEarliestStartTime(nodeIdx);
                earliestStartTimes.put(nodeIdx, est);
                earliestFinishTimes.put(nodeIdx, est + fastGraph.costs[nodeIdx]);
            }

            // 排序并选择topK
            int topK = Parameter.topK;
            readyNodes.sort((a, b) -> {
                double priorityA = fastGraph.upwardRanks[a] - earliestFinishTimes.get(a);
                double priorityB = fastGraph.upwardRanks[b] - earliestFinishTimes.get(b);
                return Double.compare(priorityB, priorityA); // 降序
            });

            if (readyNodes.size() > topK) {
                readyNodes = readyNodes.subList(0, topK);
            }

            // 并行模拟
            List<Callable<Pair<Integer, Integer>>> tasks = new ArrayList<>();
            for (int candidateIdx : readyNodes) {
                tasks.add(() -> {
                    // 创建状态快照
                    ScheduleState simState = new ScheduleState(state);

                    // 假设调度当前候选节点
                    int est = earliestStartTimes.get(candidateIdx);
                    simState.scheduleNode(candidateIdx, est);

                    // 模拟剩余调度
                    int makespan = simulateGreedySchedule(simState);
                    return new Pair<>(candidateIdx, makespan);
                });
            }

            int bestNodeIdx = -1;
            int bestMakespan = Integer.MAX_VALUE;

            try {
                List<Future<Pair<Integer, Integer>>> futures = executor.invokeAll(tasks);

                for (Future<Pair<Integer, Integer>> f : futures) {
                    Pair<Integer, Integer> res = f.get();
                    if (res.second < bestMakespan) {
                        bestMakespan = res.second;
                        bestNodeIdx = res.first;
                    }
                }
            } catch (Exception e) {
                e.printStackTrace();
            }

            // 调度最佳节点
            if (bestNodeIdx != -1) {
                int realEst = earliestStartTimes.get(bestNodeIdx);
                state.scheduleNode(bestNodeIdx, realEst);
                scheduledCount++;

                // 每完成100个节点的调度，输出一次进度信息
                if (Parameter.DEBUG && scheduledCount >= lastReportedMilestone + 100) {
                    lastReportedMilestone = (scheduledCount / 100) * 100; // 向下取整到100的倍数
                    long currentTime = System.currentTimeMillis();
                    double elapsedSeconds = (currentTime - startTimeAlgo) / 1000.0;
                    System.out.println("已调度: " + scheduledCount + "/" + totalNodes + " (" +
                            String.format("%.2f", elapsedSeconds) + "s)");
                }
            }
        }

        // 构建结果
        List<ScheduleResult> results = new ArrayList<>();
        for (int i = 0; i < fastGraph.nodes.length; i++) {
            DAGNode node = fastGraph.nodes[i];
            String uuid = fastGraph.indexToUuid.get(i);
            int startTime = state.startTimes[i];
            int finishTime = state.finishTimes[i];
            results.add(new ScheduleResult(uuid, node.name, node.typename, startTime, finishTime));
        }

        // 计算并输出总运行时间
        if (Parameter.DEBUG) {
            long endTime = System.currentTimeMillis();
            double totalElapsedSeconds = (endTime - startTimeAlgo) / 1000.0;
            System.out.println("调度完成，总运行时间: " + String.format("%.2f", totalElapsedSeconds) + "s");
        }

        // 排序结果
        results.sort(Comparator.comparingInt(r -> r.startTime));


        return results;
    }

    // 辅助类：简单的泛型对
    private static class Pair<A, B> {
        public final A first;
        public final B second;

        public Pair(A first, B second) {
            this.first = first;
            this.second = second;
        }
    }
}