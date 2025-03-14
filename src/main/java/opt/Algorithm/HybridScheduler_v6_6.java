package opt.Algorithm;

import opt.Common.*;

import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;

public class HybridScheduler_v6_6 {

    /**
     * Represents a partial schedule state for beam search
     */
    private static class PartialSchedule {
        Map<String, Integer> startTime;
        Map<String, Integer> finishTime;
        Map<String, Integer> availableTime;
        Set<String> unscheduled;
        Map<String, Integer> inDegree;
        double score; // Lower is better

        // References to graph structures
        Map<String, DAGNode> uuidToNode;
        Map<String, List<DAGEdge>> succList;
        Map<String, List<DAGEdge>> predList;

        public PartialSchedule() {
            startTime = new HashMap<>();
            finishTime = new HashMap<>();
            availableTime = new HashMap<>();
            unscheduled = new HashSet<>();
            inDegree = new HashMap<>();
            score = 0;
        }

        public PartialSchedule(PartialSchedule other) {
            startTime = new HashMap<>(other.startTime);
            finishTime = new HashMap<>(other.finishTime);
            availableTime = new HashMap<>(other.availableTime);
            unscheduled = new HashSet<>(other.unscheduled);
            inDegree = new HashMap<>(other.inDegree);
            score = other.score;

            // Share references to graph structures (no need to copy these)
            uuidToNode = other.uuidToNode;
            succList = other.succList;
            predList = other.predList;
        }

        public int getMakespan() {
            if (finishTime.isEmpty()) return 0;
            return Collections.max(finishTime.values());
        }

        // Get all ready non-zero cost nodes (in-degree = 0 and not scheduled)
        public List<String> getReadyNonZeroCostNodes() {
            List<String> result = new ArrayList<>();
            for (String uuid : unscheduled) {
                if (inDegree.get(uuid) == 0 && uuidToNode.get(uuid).cost > 0) {
                    result.add(uuid);
                }
            }
            return result;
        }

        // Get all ready zero-cost nodes
        public List<String> getReadyZeroCostNodes() {
            List<String> result = new ArrayList<>();
            for (String uuid : unscheduled) {
                if (inDegree.get(uuid) == 0 && uuidToNode.get(uuid).cost == 0) {
                    result.add(uuid);
                }
            }
            return result;
        }

        // Process all ready zero-cost nodes
        public void processZeroCostNodes() {
            List<String> zeroCostNodesToProcess = getReadyZeroCostNodes();
            while (!zeroCostNodesToProcess.isEmpty()) {
                for (String uuid : zeroCostNodesToProcess) {
                    int est = computeEarliestStartTime(uuid, predList, finishTime, uuidToNode, availableTime);
                    scheduleNode(uuid, uuidToNode.get(uuid), est, est);
                }
                zeroCostNodesToProcess = getReadyZeroCostNodes();
            }
        }

        // Schedule a node
        public void scheduleNode(String uuid, DAGNode node, int startT, int finishT) {
            startTime.put(uuid, startT);
            finishTime.put(uuid, finishT);
            if (node.cost > 0) {
                availableTime.put(node.typename, finishT);
            }
            unscheduled.remove(uuid);

            // Update in-degree of successors
            for (DAGEdge edge : succList.get(uuid)) {
                String succUuid = edge.to;
                inDegree.put(succUuid, inDegree.get(succUuid) - 1);
            }
        }

        // Evaluate this partial schedule by simulating future scheduling
        public void evaluateSchedule(Map<String, Double> upwardRanks) {
            // Calculate current makespan
            int currentMakespan = getMakespan();

            // If no nodes are scheduled yet, score is based solely on upward ranks
            if (finishTime.isEmpty()) {
                score = Double.MAX_VALUE;
                return;
            }

            // Create copies of current state for simulation
            Map<String, Integer> simStartTime = new HashMap<>(startTime);
            Map<String, Integer> simFinishTime = new HashMap<>(finishTime);
            Map<String, Integer> simAvailableTime = new HashMap<>(availableTime);
            Set<String> simUnscheduled = new HashSet<>(unscheduled);
            Map<String, Integer> simInDegree = new HashMap<>(inDegree);

            // Track simulation stats
            int simNodesScheduled = 0;
            int simTotalCost = 0;
            int iterationCount = 0;
            int maxIterations = simUnscheduled.size() * 2; // Prevent infinite loops

            // Identify zero-cost nodes for special handling
            Set<String> zeroCostNodes = new HashSet<>();
            for (String uuid : simUnscheduled) {
                if (uuidToNode.get(uuid).cost == 0) {
                    zeroCostNodes.add(uuid);
                }
            }

            // Simulate scheduling up to depth nodes
            while (!simUnscheduled.isEmpty() &&
                    (simNodesScheduled < Parameter.depth || Parameter.depth <= 0) &&
                    iterationCount < maxIterations) {

                iterationCount++;

                // First process zero-cost nodes
                List<String> zeroCostReady = new ArrayList<>();
                for (String uuid : simUnscheduled) {
                    if (simInDegree.get(uuid) == 0 && zeroCostNodes.contains(uuid)) {
                        zeroCostReady.add(uuid);
                    }
                }

                if (zeroCostReady.isEmpty() && simUnscheduled.stream().noneMatch(uuid ->
                        simInDegree.get(uuid) == 0 && !zeroCostNodes.contains(uuid))) {
                    // All remaining nodes are blocked - possible deadlock or cycle
                    break;
                }

                for (String uuid : zeroCostReady) {
                    int est = computeEarliestStartTime(uuid, predList, simFinishTime, uuidToNode, simAvailableTime);
                    simStartTime.put(uuid, est);
                    simFinishTime.put(uuid, est); // Zero cost nodes finish when they start
                    simUnscheduled.remove(uuid);

                    // Update in-degree of successors
                    for (DAGEdge edge : succList.get(uuid)) {
                        String succUuid = edge.to;
                        simInDegree.put(succUuid, simInDegree.get(succUuid) - 1);
                    }
                }

                if (simUnscheduled.isEmpty()) {
                    break;
                }

                // Process non-zero cost nodes
                List<String> readyNodes = new ArrayList<>();
                for (String uuid : simUnscheduled) {
                    if (simInDegree.get(uuid) == 0 && !zeroCostNodes.contains(uuid)) {
                        readyNodes.add(uuid);
                    }
                }

                if (readyNodes.isEmpty()) {
                    break; // No ready nodes - deadlock
                }

                // Calculate earliest start/finish times for ready nodes
                Map<String, Integer> estMap = new HashMap<>();
                Map<String, Integer> eftMap = new HashMap<>();
                for (String uuid : readyNodes) {
                    int est = computeEarliestStartTime(uuid, predList, simFinishTime, uuidToNode, simAvailableTime);
                    int eft = est + uuidToNode.get(uuid).cost;
                    estMap.put(uuid, est);
                    eftMap.put(uuid, eft);
                }

                // Choose best node using upward rank - EFT priority
                double maxPriority = Double.NEGATIVE_INFINITY;
                String bestNode = null;
                for (String uuid : readyNodes) {
                    double rank = upwardRanks.get(uuid);
                    double priority = rank - eftMap.get(uuid);
                    if (priority > maxPriority) {
                        maxPriority = priority;
                        bestNode = uuid;
                    }
                }

                if (bestNode != null) {
                    DAGNode node = uuidToNode.get(bestNode);
                    int start = estMap.get(bestNode);
                    int finish = eftMap.get(bestNode);

                    // Schedule the chosen node
                    simStartTime.put(bestNode, start);
                    simFinishTime.put(bestNode, finish);
                    simAvailableTime.put(node.typename, finish);
                    simUnscheduled.remove(bestNode);

                    // Update successor in-degrees
                    for (DAGEdge edge : succList.get(bestNode)) {
                        String succUuid = edge.to;
                        simInDegree.put(succUuid, simInDegree.get(succUuid) - 1);
                    }

                    // Count only non-zero cost nodes toward depth
                    if (node.cost > 0) {
                        simTotalCost += node.cost;
                        simNodesScheduled++;
                    }

                    // Check if we've reached the simulation depth
                    if (simNodesScheduled >= Parameter.depth && Parameter.depth > 0) {
                        break;
                    }
                }
            }

            // Calculate final makespan after simulation
            int finalMakespan = 0;
            for (Integer ft : simFinishTime.values()) {
                finalMakespan = Math.max(finalMakespan, ft);
            }

            // Calculate scheduledWork (completed + simulated)
            double scheduledWork = 0;
            for (String uuid : simFinishTime.keySet()) {
                scheduledWork += upwardRanks.getOrDefault(uuid, 0.0);
            }

            // Calculate remaining work
            double remainingWork = 0;
            for (String uuid : simUnscheduled) {
                remainingWork += upwardRanks.getOrDefault(uuid, 0.0);
            }

            // Score is a combination of:
            // 1. Makespan increase from simulation (smaller is better)
            // 2. Remaining work after simulation (smaller is better)
            // Lower score is better
            double makespanIncrease = finalMakespan - currentMakespan;

            // If no nodes were scheduled in simulation, penalize heavily
            if (simNodesScheduled == 0 && Parameter.depth > 0) {
                score = Double.MAX_VALUE;
            } else {
                // Calculate efficiency ratio similar to simulateGreedySchedule
                if (simTotalCost > 0) {
                    double efficiencyRatio = makespanIncrease / simTotalCost;
                    score = efficiencyRatio + (remainingWork / (scheduledWork + 1.0));
                } else {
                    // If no cost nodes were scheduled, use only makespan
                    score = makespanIncrease + (remainingWork / (scheduledWork + 1.0));
                }
            }
        }
    }

    public static List<ScheduleResult> scheduleDAG(DAGGraph graph) {
        // 1) Calculate upward ranks
        Map<String, Double> upwardRanks = computeUpwardRanks(graph);

        // 2) Build graph data structures
        Map<String, DAGNode> uuidToNode = new HashMap<>();
        Map<String, List<DAGEdge>> succList = new HashMap<>();
        Map<String, List<DAGEdge>> predList = new HashMap<>();
        Map<String, Integer> inDegree = new HashMap<>();

        for (DAGNode node : graph.nodes) {
            uuidToNode.put(node.uuid, node);
            succList.put(node.uuid, new ArrayList<>());
            predList.put(node.uuid, new ArrayList<>());
            inDegree.put(node.uuid, 0);
        }
        for (DAGEdge edge : graph.edges) {
            succList.get(edge.from).add(edge);
            predList.get(edge.to).add(edge);
            inDegree.put(edge.to, inDegree.get(edge.to) + 1);
        }

        // 3) Initialize beam search
        int beamWidth = Parameter.topK; // Reuse topK parameter for beam width
        List<PartialSchedule> beam = new ArrayList<>();

        // Create initial state
        PartialSchedule initialState = new PartialSchedule();
        initialState.uuidToNode = uuidToNode;
        initialState.succList = succList;
        initialState.predList = predList;

        for (DAGNode node : graph.nodes) {
            initialState.unscheduled.add(node.uuid);
            initialState.inDegree.put(node.uuid, inDegree.get(node.uuid));
        }

        // Initialize resource types
        Set<String> types = new HashSet<>();
        for (DAGNode node : graph.nodes) {
            types.add(node.typename);
        }
        for (String type : types) {
            initialState.availableTime.put(type, 0);
        }

        beam.add(initialState);

        int flag = 0;
        int totalNodes = graph.nodes.size();

        // 4) Main beam search loop
        while (true) {
            List<PartialSchedule> nextBeam = new ArrayList<>();

            // Progress tracking
            if (!beam.isEmpty()) {
                int scheduled = totalNodes - beam.get(0).unscheduled.size();
                if (scheduled >= flag) {
                    System.out.println(scheduled + "/" + totalNodes);
                    flag = scheduled + 100;
                }
            }

            // Check if all schedules in the beam are complete
            boolean allComplete = true;
            for (PartialSchedule schedule : beam) {
                if (!schedule.unscheduled.isEmpty()) {
                    allComplete = false;
                    break;
                }
            }
            if (allComplete) {
                break;
            }

            // Process each schedule in the beam in parallel
            List<CompletableFuture<List<PartialSchedule>>> futures = new ArrayList<>();

            // Create a task for each schedule in the beam
            for (PartialSchedule current : beam) {
                CompletableFuture<List<PartialSchedule>> future = CompletableFuture.supplyAsync(() -> {
                    List<PartialSchedule> results = new ArrayList<>();

                    if (current.unscheduled.isEmpty()) {
                        // Already complete, just add to results
                        results.add(current);
                        return results;
                    }

                    // Create a copy to avoid modifying the original during parallel execution
                    PartialSchedule working = new PartialSchedule(current);

                    // Process zero-cost nodes first
                    working.processZeroCostNodes();

                    // If all nodes scheduled after processing zero-cost nodes
                    if (working.unscheduled.isEmpty()) {
                        working.evaluateSchedule(upwardRanks);
                        results.add(working);
                        return results;
                    }

                    // Get ready nodes
                    List<String> readyNodes = working.getReadyNonZeroCostNodes();
                    if (readyNodes.isEmpty()) {
                        // Deadlock - no ready nodes but unscheduled nodes exist
                        // This shouldn't happen with a valid DAG
                        return results;
                    }

                    // Calculate priorities for ready nodes
                    Map<String, Double> priorities = new HashMap<>();
                    Map<String, Integer> earliestStartTimes = new HashMap<>();
                    Map<String, Integer> earliestFinishTimes = new HashMap<>();

                    for (String uuid : readyNodes) {
                        int est = computeEarliestStartTime(uuid, predList, working.finishTime, uuidToNode, working.availableTime);
                        earliestStartTimes.put(uuid, est);
                        int eft = est + uuidToNode.get(uuid).cost;
                        earliestFinishTimes.put(uuid, eft);

                        // Priority calculation - higher is better
                        double rank = upwardRanks.get(uuid);
                        priorities.put(uuid, rank - eft);
                    }

                    // Sort ready nodes by priority (higher priority first)
                    readyNodes.sort((a, b) -> Double.compare(priorities.get(b), priorities.get(a)));

                    // Limit candidates to consider
                    int candidateLimit = Math.min(beamWidth * 2, readyNodes.size());
                    List<String> candidates = readyNodes.subList(0, candidateLimit);

                    // Create a new schedule for each candidate node
                    for (String nodeId : candidates) {
                        DAGNode node = uuidToNode.get(nodeId);
                        PartialSchedule newSchedule = new PartialSchedule(working);

                        int est = earliestStartTimes.get(nodeId);
                        int eft = earliestFinishTimes.get(nodeId);

                        // Schedule the node
                        newSchedule.scheduleNode(nodeId, node, est, eft);

                        // Process any newly-ready zero-cost nodes
                        newSchedule.processZeroCostNodes();

                        // Evaluate the schedule
                        newSchedule.evaluateSchedule(upwardRanks);

                        // Add to results
                        results.add(newSchedule);
                    }

                    return results;
                });

                futures.add(future);
            }

            // Wait for all futures to complete and collect results
            try {
                CompletableFuture<Void> allFutures = CompletableFuture.allOf(
                        futures.toArray(new CompletableFuture[0])
                );

                // Wait for all tasks to complete
                allFutures.join();

                // Collect all results
                for (CompletableFuture<List<PartialSchedule>> future : futures) {
                    nextBeam.addAll(future.get());
                }
            } catch (InterruptedException | ExecutionException e) {
                System.err.println("Error in parallel execution: " + e.getMessage());
                e.printStackTrace();

                // Fallback to collecting what we can
                for (CompletableFuture<List<PartialSchedule>> future : futures) {
                    if (future.isDone() && !future.isCompletedExceptionally()) {
                        try {
                            nextBeam.addAll(future.get());
                        } catch (Exception ex) {
                            // Ignore and continue with other results
                        }
                    }
                }
            }

            // No valid next states found
            if (nextBeam.isEmpty()) {
                break;
            }

            // Sort and prune next beam (keep top beamWidth)
            nextBeam.sort(Comparator.comparingDouble(s -> s.score));
            beam = nextBeam.size() <= beamWidth ? nextBeam :
                    nextBeam.subList(0, beamWidth);
        }

        // 5) Select best complete schedule
        beam.sort(Comparator.comparingDouble(s -> s.score));
        PartialSchedule bestSchedule = beam.isEmpty() ? initialState : beam.get(0);

        // Store information about candidate nodes (reusing existing graph attribute)
        graph.candidateNodesMap = new HashMap<>();

        // 6) Build result
        List<ScheduleResult> scheduleResults = new ArrayList<>();
        for (String uuid : uuidToNode.keySet()) {
            DAGNode node = uuidToNode.get(uuid);
            int sTime = bestSchedule.startTime.getOrDefault(uuid, 0);
            int fTime = bestSchedule.finishTime.getOrDefault(uuid, 0);
            scheduleResults.add(new ScheduleResult(uuid, node.name, node.typename, sTime, fTime));
        }
        scheduleResults.sort(Comparator.comparingInt(r -> r.startTime));

        return scheduleResults;
    }

    // Compute earliest start time for a node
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
            int predFinish = finishTime.getOrDefault(predUuid, 0);
            int edgeCost = edge.cost;
            int arrivalTime = predFinish + edgeCost;
            if (arrivalTime > earliestStart) {
                earliestStart = arrivalTime;
            }
        }

        int resourceAvailableTime = availableTime.getOrDefault(type, 0);
        if (node.cost == 0) {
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
        if (node == null) {
            throw new IllegalArgumentException("节点 " + nodeId + " 不存在于图中。");
        }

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

    private static boolean validateSchedule(List<ScheduleResult> scheduleResults,
                                            Map<String, List<DAGEdge>> predList,
                                            Map<String, DAGNode> uuidToNode) {
        Map<String, Integer> scheduledStartTimes = new HashMap<>();
        Map<String, Integer> scheduledFinishTimes = new HashMap<>();

        for (ScheduleResult result : scheduleResults) {
            scheduledStartTimes.put(result.uuid, result.startTime);
            scheduledFinishTimes.put(result.uuid, result.finishTime);
        }

        // 检查依赖
        for (ScheduleResult result : scheduleResults) {
            String uuid = result.uuid;
            List<DAGEdge> predecessors = predList.get(uuid);
            for (DAGEdge edge : predecessors) {
                String predUuid = edge.from;
                int predFinish = scheduledFinishTimes.getOrDefault(predUuid, -1);
                if (predFinish == -1) {
                    System.err.println("前驱节点未调度: " + predUuid + " for node: " + uuid);
                    return false;
                }
                int requiredStart = predFinish + edge.cost;
                if (result.startTime < requiredStart) {
                    System.err.println("节点 " + uuid + " 的开始时间 " + result.startTime +
                            " 早于其前驱节点 " + predUuid + " 的完成时间 " + predFinish +
                            " + 边成本 " + edge.cost);
                    return false;
                }
            }
        }

        // 检查资源冲突
        Map<String, Map<Integer, Integer>> resourceUsage = new HashMap<>();
        for (ScheduleResult result : scheduleResults) {
            if (result.finishTime > result.startTime) {
                String type = result.typename;
                resourceUsage.putIfAbsent(type, new HashMap<>());
                Map<Integer, Integer> timeMap = resourceUsage.get(type);
                for (int time = result.startTime; time < result.finishTime; time++) {
                    timeMap.put(time, timeMap.getOrDefault(time, 0) + 1);
                    if (timeMap.get(time) > 1) {
                        throw new RuntimeException("资源类型 " + type +
                                " 在时间 " + time + " 有冲突，多个任务同时执行！");
                    }
                }
            }
        }

        System.out.println("调度结果检查通过，没有资源冲突和依赖关系被违反的情况");
        return true;
    }
}