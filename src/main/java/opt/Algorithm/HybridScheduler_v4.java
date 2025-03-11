package opt.Algorithm;

import opt.Common.*;

import java.util.*;

public class HybridScheduler_v4 {

    public static List<ScheduleResult> scheduleDAG(DAGGraph graph) {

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

        // 主调度循环
        while (!unscheduledNodes.isEmpty()) {

            // 首先处理所有入度为0且cost为0的节点
            List<String> zeroCostNodesToProcess = new ArrayList<>();
            for (String uuid : unscheduledNodes) {
                if (currentInDegree.get(uuid) == 0 && zeroCostNodes.contains(uuid)) {
                    zeroCostNodesToProcess.add(uuid);
                }
            }

            // 处理零成本节点
            for (String uuid : zeroCostNodesToProcess) {
                int currentTime = computeEarliestStartTime(uuid, predList, finishTime, uuidToNode, availableTime);
                startTime.put(uuid, currentTime);
                finishTime.put(uuid, currentTime);
                unscheduledNodes.remove(uuid);

                // 更新后继节点的入度
                for (DAGEdge edge : succList.get(uuid)) {
                    String succUuid = edge.to;
                    currentInDegree.put(succUuid, currentInDegree.get(succUuid) - 1);
                }
            }

            // 接下来处理其他节点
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
                        // 如果没有 '__', 使用当前节点的 EFT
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

            // 选择具有最高优先级的节点
            String nodeToSchedule = selectBestNode(priorities);

            // 调度节点
            DAGNode node = uuidToNode.get(nodeToSchedule);
            int estWithResource = earliestStartTimes.get(nodeToSchedule);
            int nodeCost = node.cost;
            String type = node.typename;

            // 更新开始和结束时间
            startTime.put(nodeToSchedule, estWithResource);
            finishTime.put(nodeToSchedule, estWithResource + nodeCost);

            // 更新资源可用性
            availableTime.put(type, estWithResource + nodeCost);

            // 从未调度节点中移除
            unscheduledNodes.remove(nodeToSchedule);

            // 更新后继节点的入度
            for (DAGEdge edge : succList.get(nodeToSchedule)) {
                String succUuid = edge.to;
                currentInDegree.put(succUuid, currentInDegree.get(succUuid) - 1);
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

    private static String selectBestNode(Map<String, Double> priorities) {
        String bestNode = null;
        double maxPriority = Double.NEGATIVE_INFINITY;
        for (Map.Entry<String, Double> entry : priorities.entrySet()) {
            if (entry.getValue() > maxPriority) {
                maxPriority = entry.getValue();
                bestNode = entry.getKey();
            }
        }
        return bestNode;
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
}
