package opt.Algorithm;
//检查下面代码，代码存在问题
//        某个节点被调度后，他的后继节点的入度原本是1的情况下，就会变成0，导致在下一轮循环时可以被调度，但是此时时间并没有更新，导致可能出现不可行的调度，所以某一个时间节点执行导致的后继节点入度的变化，应该在currentTime发生变化后在对后继节点入度进行修改，重新给出HybridScheduler_v5_2

import opt.Common.*;

import java.util.*;
import java.util.stream.Collectors;

public class HybridScheduler_v5 {

    public static List<ScheduleResult> scheduleDAG(DAGGraph graph, int capacity) {

        // 计算上行等级
        Map<String, Double> upwardRanks = computeUpwardRanks(graph);

        // 构建图的数据结构
        Map<String, DAGNode> uuidToNode = new HashMap<>();
        Map<String, List<DAGEdge>> succList = new HashMap<>();
        Map<String, List<DAGEdge>> predList = new HashMap<>();
        Map<String, Integer> inDegree = new HashMap<>();

        // 初始化映射
        for (DAGNode node : graph.nodes) {
            uuidToNode.put(node.uuid, node);
            succList.put(node.uuid, new ArrayList<>());
            predList.put(node.uuid, new ArrayList<>());
            inDegree.put(node.uuid, 0);
        }

        // 构建邻接列表和入度计数
        for (DAGEdge edge : graph.edges) {
            succList.get(edge.from).add(edge);
            predList.get(edge.to).add(edge);
            inDegree.put(edge.to, inDegree.get(edge.to) + 1);
        }

        // 如果不使用动态 EFT，则预计算所有节点的 EST 和 EFT，忽略资源可用性
        Map<String, Integer> est = null;
        Map<String, Integer> eft = null;
        if (!Parameter.useDynamicEFT) {
            est = computeEST(graph, uuidToNode, predList);
            eft = new HashMap<>();
            for (String uuid : est.keySet()) {
                eft.put(uuid, est.get(uuid) + uuidToNode.get(uuid).cost);
            }
        }

        // 初始化开始时间、结束时间和资源可用性
        Map<String, Integer> startTime = new HashMap<>();
        Map<String, Integer> finishTime = new HashMap<>();
        Map<String, Integer> availableTime = new HashMap<>();

        // 初始化每种类型的资源可用性
        Set<String> types = new HashSet<>();
        for (DAGNode node : graph.nodes) {
            types.add(node.typename);
        }
        for (String type : types) {
            availableTime.put(type, 0);
        }

        // 未调度的节点集合
        Set<String> unscheduledNodes = new HashSet<>(uuidToNode.keySet());

        // 跟踪当前入度计数
        Map<String, Integer> currentInDegree = new HashMap<>(inDegree);

        // 标记零成本节点
        Set<String> zeroCostNodes = new HashSet<>();
        for (DAGNode node : graph.nodes) {
            if (node.cost == 0) {
                zeroCostNodes.add(node.uuid);
            }
        }

        // 初始化资源使用和事件队列
        int currentTime = 0;
        int resourceUsed = 0;
        PriorityQueue<Event> eventQueue = new PriorityQueue<>();

        // 追踪每个节点的未完成后继数量
        Map<String, Integer> pendingSuccessors = new HashMap<>();
        for (DAGNode node : graph.nodes) {
            pendingSuccessors.put(node.uuid, succList.get(node.uuid).size());
        }

        // 追踪每个节点的前驱节点
        Map<String, List<String>> nodeToPredecessors = new HashMap<>();
        for (DAGNode node : graph.nodes) {
            nodeToPredecessors.put(node.uuid, new ArrayList<>());
        }
        for (DAGEdge edge : graph.edges) {
            nodeToPredecessors.get(edge.to).add(edge.from);
        }

        // 主调度循环
        while (!unscheduledNodes.isEmpty()) {

            // 处理所有到当前时间的事件
            while (!eventQueue.isEmpty() && eventQueue.peek().time <= currentTime) {
                Event event = eventQueue.poll();
                String nodeUuid = event.nodeUuid;
                DAGNode finishedNode = uuidToNode.get(nodeUuid);

                if (event.eventType == EventType.NODE_FINISH) {
                    // 标记节点完成
                    if (Parameter.DEBUG) {
                        System.out.println("Node finished: " + finishedNode.name + " at time: " + event.time);
                    }

                    // 处理所有前驱节点
                    for (String predUuid : nodeToPredecessors.get(nodeUuid)) {
                        int remaining = pendingSuccessors.get(predUuid) - 1;
                        pendingSuccessors.put(predUuid, remaining);
                        if (remaining == 0) {
                            // 所有后继已完成，释放前驱节点的资源
                            DAGNode predNode = uuidToNode.get(predUuid);
                            resourceUsed -= predNode.demand;
                            if (Parameter.DEBUG) {
                                System.out.println("Releasing resources from predecessor node: " + predNode.name + " at time: " + event.time+ "\tused capacity: " + resourceUsed);
                            }
                        }
                    }
                }
            }

            // 首先处理所有入度为0且cost为0的节点
            List<String> zeroCostNodesToProcess = new ArrayList<>();
            for (String uuid : unscheduledNodes) {
                if (currentInDegree.get(uuid) == 0 && zeroCostNodes.contains(uuid)) {
                    zeroCostNodesToProcess.add(uuid);
                }
            }

            // 处理零成本节点
            for (String uuid : zeroCostNodesToProcess) {
                int currentNodeTime = computeEarliestStartTime(uuid, predList, finishTime, uuidToNode, availableTime);
                startTime.put(uuid, currentNodeTime);
                finishTime.put(uuid, currentNodeTime);
                unscheduledNodes.remove(uuid);

                if (Parameter.DEBUG) {
                    System.out.println("Scheduling zero-cost node: " + uuid + " at time: " + currentNodeTime);
                }

                // 更新后继节点的入度
                for (DAGEdge edge : succList.get(uuid)) {
                    String succUuid = edge.to;
                    currentInDegree.put(succUuid, currentInDegree.get(succUuid) - 1);
                }
            }

            // 找到所有就绪节点（入度为0）
            List<String> readyNodes = new ArrayList<>();
            for (String uuid : unscheduledNodes) {
                if (currentInDegree.get(uuid) == 0) {
                    readyNodes.add(uuid);
                }
            }

            if (readyNodes.isEmpty()) {
                if (unscheduledNodes.isEmpty()) {
                    break; // 所有节点都已调度
                } else {
                    throw new RuntimeException("Graph has a cycle!");
                }
            }

            // 对于每个就绪节点，计算最早开始时间和最早完成时间
            Map<String, Integer> earliestStartTimes = new HashMap<>();
            Map<String, Integer> earliestFinishTimes = new HashMap<>();
            for (String uuid : readyNodes) {
                int estWithResource;
                if (Parameter.useDynamicEFT) {
                    estWithResource = computeEarliestStartTime(uuid, predList, finishTime, uuidToNode, availableTime);
                } else {
                    estWithResource = Math.max(est.get(uuid), availableTime.get(uuidToNode.get(uuid).typename));
                }
                earliestStartTimes.put(uuid, estWithResource);
                int eftWithResource = estWithResource + uuidToNode.get(uuid).cost;
                earliestFinishTimes.put(uuid, eftWithResource);
            }

            // 计算每个节点的优先级
            Map<String, Double> priorities = new HashMap<>();
            for (String uuid : readyNodes) {
                double rank = upwardRanks.get(uuid);
                int priorityEFT;

                DAGNode node = uuidToNode.get(uuid);
                // 处理 communication_edge 类型的节点
                if ("communication_edge".equals(node.typename)) {
                    // 使用节点名中 '_' 后面的节点的 EFT
                    String[] parts = node.name.split("_");
                    if (parts.length == 2) {
                        String dependentName = parts[1];
                        // 找到 dependentName 对应的 uuid
                        String dependentUuid = findUuidByName(uuidToNode, dependentName);
                        if (dependentUuid != null) {
                            // 根据 useDynamicEFT 选择 EFT 来源
                            if (Parameter.useDynamicEFT) {
                                priorityEFT = earliestFinishTimes.get(dependentUuid);
                            } else {
                                priorityEFT = eft.get(dependentUuid);
                            }
                        } else {
                            // 找不到则使用自己的 EFT
                            priorityEFT = earliestFinishTimes.get(uuid);
                        }
                    } else {
                        // 如果没有 '_', 使用当前节点的 EFT
                        priorityEFT = earliestFinishTimes.get(uuid);
                    }
                } else {
                    // 根据 useDynamicEFT 选择 EFT 来源
                    if (Parameter.useDynamicEFT) {
                        priorityEFT = earliestFinishTimes.get(uuid);
                    } else {
                        priorityEFT = eft.get(uuid);
                    }
                }

                if (Parameter.DEBUG) {
                    System.out.println("Node: " + node.name + ", Rank: " + rank + ", EFT: " + priorityEFT);
                }

                // 计算优先级
                double priority;
                if(Parameter.priorityType == 0){
                    priority = rank - priorityEFT;
                }
                else if(Parameter.priorityType == 1){
                    priority = rank;
                }
                else{
                    priority = - priorityEFT;
                }
                priorities.put(uuid, priority);
            }

            if (Parameter.DEBUG) {
                System.out.println("--------------------");
            }

            // 根据优先级排序就绪节点
            List<String> sortedReadyNodes = readyNodes.stream()
                    .sorted((a, b) -> Double.compare(priorities.get(b), priorities.get(a)))
                    .collect(Collectors.toList());

            boolean nodeScheduled = false;

            for (String nodeUuid : sortedReadyNodes) {
                DAGNode node = uuidToNode.get(nodeUuid);
                int estWithResource;
                if (Parameter.useDynamicEFT) {
                    estWithResource = computeEarliestStartTime(nodeUuid, predList, finishTime, uuidToNode, availableTime);
                } else {
                    estWithResource = Math.max(est.get(nodeUuid), availableTime.get(node.typename));
                }

                // 确保当前时间至少为 estWithResource
                currentTime = Math.max(currentTime, estWithResource);

                // 检查资源是否足够
                if (resourceUsed + node.demand <= capacity) {
                    // 安排节点
                    startTime.put(nodeUuid, currentTime);
                    finishTime.put(nodeUuid, currentTime + node.cost);
                    resourceUsed += node.demand;
                    unscheduledNodes.remove(nodeUuid);

                    if (Parameter.DEBUG) {
                        System.out.println("Scheduling node: " + node.name + " at time: " + currentTime + " with demand: " + node.demand + "\tused capacity: " + resourceUsed);
                    }

                    // 更新资源类型的可用时间（仅针对 cost != 0 的节点）
                    if (node.cost != 0) {
                        availableTime.put(node.typename, currentTime + node.cost);
                    }

                    // 添加节点完成事件
                    eventQueue.add(new Event(currentTime + node.cost, nodeUuid, EventType.NODE_FINISH));

                    // 更新后继节点的入度
                    for (DAGEdge edge : succList.get(nodeUuid)) {
                        String succUuid = edge.to;
                        currentInDegree.put(succUuid, currentInDegree.get(succUuid) - 1);
                    }

                    nodeScheduled = true;
                    break; // 每次只调度一个节点
                }
            }

            if (!nodeScheduled) {
                // 如果当前时间无法调度任何节点，跳到下一个事件的时间
                if (!eventQueue.isEmpty()) {
                    currentTime = eventQueue.peek().time;
                } else {
                    // 收集所有入度为0的节点编号
                    List<String> readyNodeIds = readyNodes.stream()
                            .collect(Collectors.toList());
                    // 抛出异常并包含这些节点编号
                    throw new RuntimeException("Cannot schedule any node due to resource constraints. Ready nodes: " + String.join(", ", readyNodeIds));
                }
            }

        }

        // 准备调度结果
        List<ScheduleResult> scheduleResults = new ArrayList<>();
        for (String uuid : uuidToNode.keySet()) {
            DAGNode node = uuidToNode.get(uuid);
            int sTime = startTime.get(uuid);
            int fTime = finishTime.get(uuid);
            scheduleResults.add(new ScheduleResult(uuid, node.name, node.typename, sTime, fTime));
        }

        // 按开始时间排序
        scheduleResults.sort(Comparator.comparingInt(r -> r.startTime));

        return scheduleResults;
    }

    private static String findUuidByName(Map<String, DAGNode> uuidToNode, String name) {
        for (Map.Entry<String, DAGNode> entry : uuidToNode.entrySet()) {
            if (entry.getValue().name.equals(name)) {
                return entry.getKey();
            }
        }
        return null;
    }

    private static Map<String, Integer> computeEST(DAGGraph graph,
                                                   Map<String, DAGNode> uuidToNode,
                                                   Map<String, List<DAGEdge>> predList) {
        Map<String, Integer> est = new HashMap<>();
        Map<String, Integer> inDegree = new HashMap<>();

        // 初始化入度
        for (DAGNode node : graph.nodes) {
            inDegree.put(node.uuid, predList.get(node.uuid).size());
        }

        // 创建队列，添加所有入度为0的节点
        Queue<String> queue = new LinkedList<>();
        for (String uuid : inDegree.keySet()) {
            if (inDegree.get(uuid) == 0) {
                queue.add(uuid);
                est.put(uuid, 0);
            }
        }

        // 进行拓扑排序并计算 EST
        while (!queue.isEmpty()) {
            String uuid = queue.poll();
            int nodeEst = est.get(uuid);
            int nodeEft = nodeEst + uuidToNode.get(uuid).cost;

            for (DAGEdge edge : graph.edges) {
                if (edge.from.equals(uuid)) {
                    String succUuid = edge.to;
                    int succEst = est.getOrDefault(succUuid, 0);
                    int arrivalTime = nodeEft + edge.cost;
                    if (arrivalTime > succEst) {
                        est.put(succUuid, arrivalTime);
                    }
                    inDegree.put(succUuid, inDegree.get(succUuid) - 1);
                    if (inDegree.get(succUuid) == 0) {
                        queue.add(succUuid);
                    }
                }
            }
        }

        return est;
    }

    private static double computeUpwardRankForNode(String nodeId,
                                                   DAGGraph graph,
                                                   Map<String, List<DAGEdge>> succList,
                                                   Map<String, Double> upwardRanks) {

        if (upwardRanks.containsKey(nodeId)) {
            return upwardRanks.get(nodeId);
        }

        DAGNode node = null;
        for (DAGNode n : graph.nodes) {
            if (n.uuid.equals(nodeId)) {
                node = n;
                break;
            }
        }
        assert node != null;
        double maxSuccRank = 0;
        for (DAGEdge edge : succList.get(nodeId)) {
            String succId = edge.to;
            double succRank = computeUpwardRankForNode(succId, graph, succList, upwardRanks);
            double rank = edge.cost + succRank;
            if (rank > maxSuccRank) {
                maxSuccRank = rank;
            }
        }

        double nodeRank = node.cost + maxSuccRank;
        upwardRanks.put(nodeId, nodeRank);
        return nodeRank;
    }

    private static Map<String, Double> computeUpwardRanks(DAGGraph graph) {
        Map<String, Double> upwardRanks = new HashMap<>();
        Map<String, List<DAGEdge>> succList = new HashMap<>();

        for (DAGNode node : graph.nodes) {
            succList.put(node.uuid, new ArrayList<>());
        }
        for (DAGEdge edge : graph.edges) {
            succList.get(edge.from).add(edge);
        }

        for (DAGNode node : graph.nodes) {
            computeUpwardRankForNode(node.uuid, graph, succList, upwardRanks);
        }

        return upwardRanks;
    }

    private static int computeEarliestStartTime(String uuid,
                                                Map<String, List<DAGEdge>> predList,
                                                Map<String, Integer> finishTime,
                                                Map<String, DAGNode> uuidToNode,
                                                Map<String, Integer> availableTime) {
        DAGNode node = uuidToNode.get(uuid);
        String type = node.typename;

        int earliestStart = 0;
        for (DAGEdge edge : predList.get(uuid)) {
            String predUuid = edge.from;
            int predFinish = finishTime.get(predUuid);
            int edgeCost = edge.cost;
            int arrivalTime = predFinish + edgeCost;
            if (arrivalTime > earliestStart) {
                earliestStart = arrivalTime;
            }
        }

        int resourceAvailableTime = availableTime.get(type);

        if (node.cost == 0) {
            // 对于零成本节点，不考虑资源可用性
            return earliestStart;
        } else {
            return Math.max(earliestStart, resourceAvailableTime);
        }
    }

}
