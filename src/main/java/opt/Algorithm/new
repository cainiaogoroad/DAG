package opt.Algorithm;

import opt.Common.*;
import java.util.*;

/**
 * DAGMemoryOptimizer_v1 - 优化版本的DAG调度内存优化器
 * 集成了SearchSolution和ScheduleResult之间的转换功能
 * 改进了内存优化逻辑，利用时间窗口分析进行更精确的优化
 */
public class DAGMemoryOptimizer {
    // 内存分析数据结构
    public static class MemoryProfile {
        public double maxMemory; // 修改为double类型
        public int peakTime;
        public String peakNode;
        public Map<Integer, Integer> memoryOverTime;

        public MemoryProfile(double maxMemory, int peakTime, String peakNode, Map<Integer, Integer> memoryOverTime) {
            this.maxMemory = maxMemory;
            this.peakTime = peakTime;
            this.peakNode = peakNode;
            this.memoryOverTime = memoryOverTime;
        }
    }

    /**
     * 结合结果和内存分析的封装类
     */
    public static class ScheduleWithMemory {
        public List<ScheduleResult> results;
        public MemoryProfile profile;

        public ScheduleWithMemory(List<ScheduleResult> results, MemoryProfile profile) {
            this.results = results;
            this.profile = profile;
        }
    }

    /**
     * 将SearchSolution转换为List<ScheduleResult>
     * 要求：完全按照 SearchSolution.solution 中各类型节点的顺序进行调度
     * － 只有当节点入度为0且正好是该类型中顺序列表的下一个节点时，才允许调度
     * － 同一类型的节点调度时必须顺序执行，记录该类型资源占用情况，更新该类型下一个节点可开始的时间
     * 若无法构造合法调度（例如依赖冲突或顺序不一致），则返回空调度结果，内存峰值设置为 Double.MAX_VALUE
     *
     * @param solution 搜索解决方案（其中 solution.solution 为 Map&lt;String, List&lt;String&gt;&gt;，键为类型，值为该类型节点 UUID 的有序列表）
     * @param graph    DAG图
     * @return 包含调度结果和内存分析的 ScheduleWithMemory 对象
     */
    public static ScheduleWithMemory toScheduleResults(SearchSolution solution, DAGGraph graph) {
        // 1. 构造每种类型对应的有序列表（直接使用 solution 中的顺序）
        Map<String, List<String>> typeToList = solution.solution;

        // 2. 获取所有选中的节点 UUID，并构造 UUID 到 DAGNode 的映射
        Set<String> selected = new HashSet<>();
        for (List<String> list : typeToList.values()) {
            selected.addAll(list);
        }
        Map<String, DAGNode> uuidToNode = new HashMap<>();
        for (DAGNode node : graph.nodes) {
            if (selected.contains(node.uuid)) {
                uuidToNode.put(node.uuid, node);
            }
        }

        // 3. 计算图中各节点的入度（只考虑选中的节点）
        Map<String, Integer> inDegree = new HashMap<>();
        for (String uuid : selected) {
            inDegree.put(uuid, 0);
        }
        for (DAGEdge edge : graph.edges) {
            if (selected.contains(edge.from) && selected.contains(edge.to)) {
                inDegree.put(edge.to, inDegree.get(edge.to) + 1);
            }
        }

        // 4. 对于每个类型，记录其顺序指针和资源可用时间（初始均为0）
        Map<String, Integer> typePointer = new HashMap<>();    // 指向下一个待调度的节点在列表中的索引
        Map<String, Integer> typeAvailable = new HashMap<>();    // 该类型资源最早可用时间
        for (String type : typeToList.keySet()) {
            typePointer.put(type, 0);
            typeAvailable.put(type, 0);
        }

        // 5. 使用队列调度所有入度为0的节点
        Queue<String> ready = new LinkedList<>();
        for (Map.Entry<String, Integer> entry : inDegree.entrySet()) {
            if (entry.getValue() == 0) {
                ready.offer(entry.getKey());
            }
        }

        List<ScheduleResult> schedule = new ArrayList<>();
        Map<String, Integer> scheduledFinish = new HashMap<>(); // 记录每个已调度节点的完成时间
        int scheduledCount = 0;

        // 当队列不空且未调度节点数未达总数时循环
        while (!ready.isEmpty() && scheduledCount < selected.size()) {
            boolean progress = false;
            int size = ready.size();
            List<String> tempList = new ArrayList<>(); // 用于保存暂时未满足类型顺序要求的节点

            for (int i = 0; i < size; i++) {
                String uuid = ready.poll();
                DAGNode node = uuidToNode.get(uuid);
                String type = node.typename;
                List<String> orderList = typeToList.get(type);
                int pointer = typePointer.get(type);

                // 判断该节点是否为该类型顺序中的下一个待调度节点
                if (pointer < orderList.size() && orderList.get(pointer).equals(uuid)) {
                    // 满足顺序要求，则调度该节点
                    // 计算依赖约束：所有前驱节点调度完成时间加上对应边成本的最大值
                    int depReady = 0;
                    for (DAGEdge edge : graph.edges) {
                        if (edge.to.equals(uuid) && selected.contains(edge.from)) {
                            if (scheduledFinish.containsKey(edge.from)) {
                                depReady = Math.max(depReady, scheduledFinish.get(edge.from) + edge.cost);
                            }
                        }
                    }
                    // 同时受该类型资源占用情况影响
                    int earliestStart = Math.max(typeAvailable.get(type), depReady);
                    int startTime = earliestStart;
                    int finishTime = startTime + node.cost;

                    ScheduleResult result = new ScheduleResult(uuid, node.name, type, startTime, finishTime);
                    schedule.add(result);
                    scheduledFinish.put(uuid, finishTime);
                    scheduledCount++;
                    progress = true;

                    // 更新该类型的资源可用时间和顺序指针
                    typeAvailable.put(type, finishTime);
                    typePointer.put(type, pointer + 1);

                    // 对于该节点的每个后继节点（边 from -> to），减少其入度，若入度为0，则加入队列
                    for (DAGEdge edge : graph.edges) {
                        if (edge.from.equals(uuid) && selected.contains(edge.to)) {
                            int newDeg = inDegree.get(edge.to) - 1;
                            inDegree.put(edge.to, newDeg);
                            if (newDeg == 0) {
                                ready.offer(edge.to);
                            }
                        }
                    }
                } else {
                    // 该节点虽然入度为0，但不是其类型列表中下一个待调度节点，暂存后续再试
                    tempList.add(uuid);
                }
            }
            // 将未满足顺序要求的节点重新放入队列
            for (String s : tempList) {
                ready.offer(s);
            }
            // 如果一轮下来没有任何节点调度成功，则说明顺序与依赖冲突，调度失败
            if (!progress && !ready.isEmpty()) {
                MemoryProfile failureProfile = new MemoryProfile(Double.MAX_VALUE, 0, "", new TreeMap<>());
                return new ScheduleWithMemory(new ArrayList<>(), failureProfile);
            }
        }

        // 若调度节点数不足，则调度失败
        if (scheduledCount != selected.size()) {
            MemoryProfile failureProfile = new MemoryProfile(Double.MAX_VALUE, 0, "", new TreeMap<>());
            return new ScheduleWithMemory(new ArrayList<>(), failureProfile);
        }

        // 可选：按开始时间排序
        schedule.sort(Comparator.comparingInt(ScheduleResult::getStartTime));
        MemoryProfile profile = calculateMemoryUsage(graph, schedule);
        return new ScheduleWithMemory(schedule, profile);
    }

    /**
     * 将List<ScheduleResult>转换为SearchSolution
     *
     * @param results ScheduleResult对象列表
     * @return SearchSolution对象
     */
    public static SearchSolution toSearchSolution(List<ScheduleResult> results) {
        SearchSolution solution = new SearchSolution();
        solution.solution = new HashMap<>();

        for (ScheduleResult result : results) {
            String typename = result.getTypename();
            String uuid = result.getUuid();

            if (!solution.solution.containsKey(typename)) {
                solution.solution.put(typename, new ArrayList<>());
            }
            solution.solution.get(typename).add(uuid);
        }

        return solution;
    }

    /**
     * 根据调度计算内存使用情况
     */
    public static MemoryProfile calculateMemoryUsage(DAGGraph graph, List<ScheduleResult> results) {
        // 快速查找的映射
        Map<String, DAGNode> nodeMap = new HashMap<>();
        for (DAGNode node : graph.nodes) {
            nodeMap.put(node.uuid, node);
        }

        // 构建依赖图
        Map<String, List<String>> dependents = new HashMap<>();  // 节点到其依赖者的映射
        Map<String, List<String>> dependencies = new HashMap<>(); // 节点到其依赖项的映射

        // 初始化映射
        for (String nodeUuid : nodeMap.keySet()) {
            dependents.put(nodeUuid, new ArrayList<>());
            dependencies.put(nodeUuid, new ArrayList<>());
        }

        // 填充依赖映射
        for (DAGEdge edge : graph.edges) {
            dependents.get(edge.from).add(edge.to);
            dependencies.get(edge.to).add(edge.from);
        }

        // 跟踪执行时间
        int maxTime = 0;
        Map<Integer, List<String>> startTimeMap = new HashMap<>();
        Map<Integer, List<String>> endTimeMap = new HashMap<>();

        for (ScheduleResult result : results) {
            startTimeMap.computeIfAbsent(result.getStartTime(), k -> new ArrayList<>()).add(result.getUuid());
            endTimeMap.computeIfAbsent(result.getFinishTime(), k -> new ArrayList<>()).add(result.getUuid());
            maxTime = Math.max(maxTime, result.getFinishTime());
        }

        // 计算随时间变化的内存使用情况
        Map<Integer, Integer> memoryOverTime = new TreeMap<>();
        int currentMemory = 0;
        double maxMemory = 0;
        int peakTime = 0;
        String peakNode = "";

        // 跟踪活动节点及其剩余依赖者
        Map<String, Integer> remainingDependents = new HashMap<>();
        for (String nodeUuid : nodeMap.keySet()) {
            remainingDependents.put(nodeUuid, dependents.get(nodeUuid).size());
        }

        // 模拟执行
        for (int time = 0; time <= maxTime; time++) {
            // 在此时间开始的节点
            if (startTimeMap.containsKey(time)) {
                for (String uuid : startTimeMap.get(time)) {
                    if (nodeMap.containsKey(uuid) && nodeMap.get(uuid).cost != 0) {
                        currentMemory += nodeMap.get(uuid).demand;
                    }
                }
            }

            // 在此时间结束的节点
            if (endTimeMap.containsKey(time)) {
                for (String uuid : endTimeMap.get(time)) {
                    // 减少依赖项的剩余依赖者
                    if (dependencies.containsKey(uuid)) {
                        for (String dep : dependencies.get(uuid)) {
                            if (remainingDependents.containsKey(dep)) {
                                remainingDependents.put(dep, remainingDependents.get(dep) - 1);
                                // 如果没有更多依赖者，释放内存
                                if (remainingDependents.get(dep) == 0 &&
                                        nodeMap.containsKey(dep) &&
                                        nodeMap.get(dep).cost != 0) {
                                    currentMemory -= nodeMap.get(dep).demand;
                                }
                            }
                        }
                    }
                }
            }

            memoryOverTime.put(time, currentMemory);

            // 跟踪峰值内存使用
            if (currentMemory > maxMemory) {
                maxMemory = currentMemory;
                peakTime = time;
                // 从在此时间开始的节点中选择第一个作为参考
                if (startTimeMap.containsKey(time)) {
                    for (String uuid : startTimeMap.get(time)) {
                        if (nodeMap.containsKey(uuid) && nodeMap.get(uuid).cost != 0) {
                            peakNode = uuid;
                            break;
                        }
                    }
                }
            }
        }

        return new MemoryProfile(maxMemory, peakTime, peakNode, memoryOverTime);
    }

    /**
     * 优化内存使用的改进算法
     * 新的策略：
     * 1. 根据当前调度的内存配置，获得峰值时间 peakTime。
     * 2. 对于当前解中每个类型，在该类型的有序列表中查找第一个“执行”于 peakTime 的节点 T。
     * 3. 对于该类型，计算候选范围[minPosition, maxPosition]，并依次尝试将该范围内的每个候选节点（一次只移动一个）从原位置移除后插入到 T 之前，构造新的解。
     * 4. 对所有不同类型构造的解中，选择内存峰值更低的最佳解。
     *
     * @param graph DAG图
     * @param results 当前调度结果
     * @param localSearchSize 局部搜索范围大小
     * @return 优化后的调度结果
     */
    public static List<ScheduleResult> optimizeMemoryUsage(DAGGraph graph, List<ScheduleResult> results, int localSearchSize) {
        // 计算初始内存配置
        MemoryProfile profile = calculateMemoryUsage(graph, results);
        System.out.println("初始峰值内存: " + profile.maxMemory + " 在时间 " + profile.peakTime +
                ", 由节点 " + profile.peakNode + " 引起");

        // 将当前调度转换为SearchSolution，便于修改
        SearchSolution currentSolution = toSearchSolution(results);
        // 构造一个UUID到调度结果的映射，便于查找节点的开始/结束时间
        Map<String, ScheduleResult> uuidToResult = new HashMap<>();
        for (ScheduleResult sr : results) {
            uuidToResult.put(sr.getUuid(), sr);
        }
        int peakTime = profile.peakTime;

        // 对每个类型，查找在peakTime执行的节点 T（即：startTime <= peakTime < finishTime）
        // 注意：每个类型只选取第一个满足条件的节点
        Map<String, Integer> typeToTIndex = new HashMap<>();
        for (Map.Entry<String, List<String>> entry : currentSolution.solution.entrySet()) {
            String type = entry.getKey();
            List<String> nodeList = entry.getValue();
            for (int i = 0; i < nodeList.size(); i++) {
                String uuid = nodeList.get(i);
                if (uuidToResult.containsKey(uuid)) {
                    ScheduleResult sr = uuidToResult.get(uuid);
                    if (sr.getStartTime() <= peakTime && peakTime < sr.getFinishTime()) {
                        typeToTIndex.put(type, i);
                        break; // 选取第一个满足条件的节点作为 T
                    }
                }
            }
        }

        // 记录最佳解及其内存峰值
        List<ScheduleResult> bestResults = results;
        double bestMemory = profile.maxMemory;

        // 针对每个有 T 的类型进行候选节点的插入尝试
        for (Map.Entry<String, Integer> typeEntry : typeToTIndex.entrySet()) {
            String type = typeEntry.getKey();
            int T_index = typeEntry.getValue();
            List<String> typeNodes = currentSolution.solution.get(type);
            int minPos = Math.max(0, T_index - localSearchSize);
            int maxPos = Math.min(typeNodes.size() - 1, T_index + localSearchSize);

            // 保存当前类型中 T 的 uuid（用于后续查找其位置）
            String T_uuid = typeNodes.get(T_index);

            // 对候选范围内的每个节点（排除 T 本身）尝试移动到 T 之前
            for (int candidatePos = minPos; candidatePos <= maxPos; candidatePos++) {
                if (candidatePos == T_index) continue; // 跳过 T 自身

                // 创建 SearchSolution 的深拷贝
                SearchSolution testSolution = new SearchSolution();
                testSolution.solution = new HashMap<>();
                for (Map.Entry<String, List<String>> e : currentSolution.solution.entrySet()) {
                    testSolution.solution.put(e.getKey(), new ArrayList<>(e.getValue()));
                }
                // 针对当前类型，修改其节点顺序
                List<String> newTypeNodes = testSolution.solution.get(type);
                // 记录候选节点
                String candidateNode = newTypeNodes.get(candidatePos);
                // 移除候选节点
                newTypeNodes.remove(candidatePos);
                // 重新查找 T 在当前列表中的索引（注意候选节点移除后索引可能已发生变化）
                int newT_index = newTypeNodes.indexOf(T_uuid);
                // 将候选节点插入到 T 之前（即插入位置为 newT_index 位置）
                newTypeNodes.add(newT_index, candidateNode);
                if(candidateNode.equals("477_478"))
                    System.out.println("debug");

                // 转换为调度结果，并计算内存使用情况
                ScheduleWithMemory scheduleWithMemory = toScheduleResults(testSolution, graph);
                MemoryProfile testProfile = scheduleWithMemory.profile;
                System.out.println("类型 [" + type + "] 中将节点 " + candidateNode + " 移动到节点 " + T_uuid +
                        " 之前，新峰值内存 = " + testProfile.maxMemory);

                // 如果新解内存峰值降低，则更新最佳解
                if (testProfile.maxMemory < bestMemory) {
                    bestMemory = testProfile.maxMemory;
                    bestResults = scheduleWithMemory.results;
                }
            }
        }

        if (bestMemory < profile.maxMemory) {
            System.out.println("找到更好的解，优化后的峰值内存: " + bestMemory +
                    " (减少了 " + (profile.maxMemory - bestMemory) + ")");
        } else {
            System.out.println("未找到更好的解。保持原始调度。");
        }
        return bestResults;
    }

    /**
     * 尝试多次迭代优化以获得更好的结果
     */
    public static List<ScheduleResult> iterativeOptimize(DAGGraph graph, List<ScheduleResult> results, int maxIterations) {
        List<ScheduleResult> currentBest = results;
        MemoryProfile initialProfile = calculateMemoryUsage(graph, currentBest);
        int initialPeakMemory = (int) initialProfile.maxMemory;
        System.out.println("开始迭代优化。初始峰值内存: " + initialPeakMemory);
        for (int i = 0; i < maxIterations; i++) {
            List<ScheduleResult> optimized = optimizeMemoryUsage(graph, currentBest, Parameter.localSearchSize);
            MemoryProfile optimizedProfile = calculateMemoryUsage(graph, optimized);
            if (optimizedProfile.maxMemory < initialProfile.maxMemory) {
                System.out.println("迭代 " + (i + 1) + ": 内存从 " +
                        initialProfile.maxMemory + " 减少到 " + optimizedProfile.maxMemory);
                currentBest = optimized;
                initialProfile = optimizedProfile;
            } else {
                System.out.println("迭代 " + (i + 1) + ": 没有进一步改进。停止。");
                break;
            }
        }
        MemoryProfile finalProfile = calculateMemoryUsage(graph, currentBest);
        System.out.println("优化完成。最终峰值内存: " + finalProfile.maxMemory +
                " (减少了 " + (initialPeakMemory - finalProfile.maxMemory) + ")");
        return currentBest;
    }

    /**
     * 打印内存配置文件信息
     */
    public static void printMemoryProfile(MemoryProfile profile) {
        System.out.println("最大内存: " + profile.maxMemory);
        System.out.println("最大内存 (MB): " + (profile.maxMemory / 1024.0 / 1024.0));
        System.out.println("最大内存 (GB): " + (profile.maxMemory / 1024.0 / 1024.0 / 1024.0));
        System.out.println("峰值时间: " + profile.peakTime);
        System.out.println("峰值节点: " + profile.peakNode);
    }

    /**
     * 获取调度的makespan（最晚节点的结束时间）
     */
    public static int getScheduleMakespan(List<ScheduleResult> results) {
        int makespan = 0;
        for (ScheduleResult result : results) {
            makespan = Math.max(makespan, result.getFinishTime());
        }
        return makespan;
    }
}
