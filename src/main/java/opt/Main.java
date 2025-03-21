package opt;

import opt.Algorithm.*;
//import Archive.*;
import opt.Common.DAGGraph;
import opt.Common.DAGNode;
import opt.Common.Parameter;
import opt.Common.ScheduleResult;
import opt.Utils.*;

import java.util.List;


public class Main {
//
//    public static void main(String[] args) {
//        if (args.length < 1) {
//            System.out.println("Usage: java -jar DAG-1.0-SNAPSHOT.jar <input_json_path> [output_json_path]");
//            System.exit(1);
//        }
//
//        String inputPath = args[0];
//        String outputPath;
//
//        // 如果提供了输出路径，使用提供的路径；否则，基于输入路径生成输出路径
//        if (args.length >= 2) {
//            outputPath = args[1];
//        } else {
//            outputPath = inputPath.replace(".json", "_output.json");
//        }
//
//        try {
//            double res = solveAndOpt(inputPath, outputPath);
//            System.out.println("result: " + res);
//        } catch (Exception e) {
//            System.err.println("Error processing file: " + e.getMessage());
//            e.printStackTrace();
//            System.exit(1);
//        }
//    }

    public static void main(String[] args) {
//        String path = "demo";
//        String path = "random_data";
//        String path = "antopt_ret/gantt_before_ReorderPassAntOPTDataAnalyseN100R0.4";
//        String path = "gantt_before_ReorderPassWithRandomN200R0";
//        String path = "tp8_dp2_space_gantt_before_SyncTensorsGraph.33239_spmd";
//        String path = "gantt_before_SyncTensorsGraph.33142_spmd";
//        String path = "gantt_before_SyncTensorsGraph.56010_spmd";
//        String path = "mem_gantt_before_SyncTensorsGraph.33240_spmd";
//        String path = "mem_gantt_before_SyncTensorsGraph.33241_spmd";
        String path = "tp1_gantt_before_SyncTensorsGraph.33240_spmd";
//        String pathset[] = {"tp1_gantt_before_SyncTensorsGraph.33240_spmd", "tp2_gantt_before_SyncTensorsGraph.33240_spmd",
//                "tp4_gantt_before_SyncTensorsGraph.33240_spmd", "tp8_gantt_before_SyncTensorsGraph.33240_spmd"};
//
//        for (int i = 0; i < 4; i++) {
//            System.out.println(solve("data/" + pathset[i] + ".json", "-1"));
//        }

//           solveMultiParam();
          solve("data/" + path + ".json","-1");
//          solveAndOpt("data/" + path + ".json","-1");
    }

    public static void solveMultiParam() {
//        String path = "demo";
//        String path = "random_data";
//        String path = "gantt_before_ReorderPassAntOPTDataAnalyseN100R0.4";
//        String path = "gantt_before_ReorderPassWithRandomN200R0";
//        String path = "tp8_dp2_space_gantt_before_SyncTensorsGraph.33239_spmd";
        String path = "gantt_before_SyncTensorsGraph.33142_spmd";
//        String path = "gantt_before_SyncTensorsGraph.56010_spmd";
        DAGGraph graph = DAGGraphReader.readGraphFromJSON("data/" + path + ".json");
//        graph.printLongestPathDistribution();
        CommunicationEdgePreprocessing.createCommunicationNodes(graph);

        for (int i = 0; i < 1; i++) {
            for (int j = 0; j < 1; j++) {
                Parameter.useDynamicEFT = i == 0;
                Parameter.priorityType = j;
                System.out.println("input node size: " + graph.nodes.size());
                long startTime = System.nanoTime();

//                List<ScheduleResult> results = HybridScheduler_v5_8.scheduleDAG(graph, 59 * 1024 * 1024);
//                List<ScheduleResult> results = HybridScheduler_v5_8.scheduleDAG(graph, 90.0 * 1024 * 1024 * 1024);
                List<ScheduleResult> results = HybridScheduler_v4_3.scheduleDAG(graph);
                // 记录结束时间
                long endTime = System.nanoTime();
                // 计算执行时间
                long duration = endTime - startTime; // 单位：纳秒
                // 将时间转换为秒
                double durationInMilliseconds = duration / 1_000_000_000.0;
                System.out.println("scheduleDAG Execution time: " + durationInMilliseconds + " s");

                int totalExecutionTime = results.stream().mapToInt(r -> r.finishTime).max().orElse(0);
                System.out.println(totalExecutionTime + "\t --> useDynamicEFT: " + Parameter.useDynamicEFT + "\t priorityType: " + Parameter.priorityType);
                System.out.println("output node size: " + results.size());
//                ResultCheck.check(results);
                JsonSaver.saveResult(results, "output/" + path + "_" + totalExecutionTime + "_output.json", graph);
            }
        }
    }


    public static double solve(String path, String outputPath) {
        Parameter.DEBUG = false;
        DAGGraph graph = DAGGraphReader.readGraphFromJSON(path);
        CommunicationEdgePreprocessing.createCommunicationNodes(graph);
//        graph.printLongestPathDistribution();
        if (Parameter.DEBUG) {
            System.out.println("input node size: " + graph.nodes.size());
            System.out.println(Parameter.alpha + " " + Parameter.beta + " " + Parameter.gamma + " " + Parameter.delta);
        }

        long startTime = System.nanoTime();

//        List<ScheduleResult> results = HybridScheduler_v5_8.scheduleDAG(graph, 59 * 1024 * 1024);
//        List<ScheduleResult> results = HybridScheduler_v5_8.scheduleDAG(graph, 90.0 * 1024 * 1024 * 1024);
//        List<ScheduleResult> results = HybridScheduler_v4_3.scheduleDAG(graph);
//        List<ScheduleResult> results = HybridScheduler_v6_7.scheduleDAG(graph);
        List<ScheduleResult> results = HybridScheduler_v6_7.scheduleDAG(graph);
//        List<ScheduleResult> results = HybridScheduler_v6_8.scheduleDAG(graph);
        // 记录结束时间
        long endTime = System.nanoTime();
        // 计算执行时间
        long duration = endTime - startTime; // 单位：纳秒
        // 将时间转换为秒
        double durationInMilliseconds = duration / 1_000_000_000.0;
        int totalExecutionTime = results.stream().mapToInt(r -> r.finishTime).max().orElse(0);

        if (Parameter.DEBUG) {
            System.out.println("scheduleDAG Execution time: " + durationInMilliseconds + " s");
            System.out.println("makesapn: " + totalExecutionTime);
            System.out.println("output node size: " + results.size());
        }


//                ResultCheck.check(results);
        if (outputPath.equals("-1"))
            outputPath = path.replace(".json", "_" + totalExecutionTime + "_output.json").replace("data", "output");
        JsonSaver.saveResult(results, outputPath, graph);
        return totalExecutionTime;
    }



    public static double solveAndOpt(String path, String outputPath) {
        //Parameter.DEBUG = true;
        DAGGraph graph = DAGGraphReader.readGraphFromJSON(path);
        CommunicationEdgePreprocessing.createCommunicationNodes(graph);

        if (Parameter.DEBUG) {
            System.out.println("input node size: " + graph.nodes.size());
        }

        // 初始调度计时
        long startTime = System.nanoTime();
        List<ScheduleResult> results = HybridScheduler_v6_7.scheduleDAG(graph);
        long endTime = System.nanoTime();

        // 计算初始调度执行时间
        double initialSchedulingTime = (endTime - startTime) / 1_000_000_000.0;
        int initialMakespan = results.stream().mapToInt(r -> r.finishTime).max().orElse(0);

        if (Parameter.DEBUG) {
            System.out.println("Initial scheduling time: " + initialSchedulingTime + " s");
            System.out.println("Initial makespan: " + initialMakespan);
            System.out.println("Initial schedule size: " + results.size());
        }

        // 应用局部搜索优化
        long localSearchStartTime = System.nanoTime();

        // 设置局部搜索参数
        int iterations = 20;      // 局部搜索迭代次数

        // 执行局部搜索优化
        List<ScheduleResult> optimizedResults = DAGLocalSearch.iterativeOptimize(graph, results, iterations);

        long localSearchEndTime = System.nanoTime();
        double localSearchTime = (localSearchEndTime - localSearchStartTime) / 1_000_000_000.0;

        // 计算优化后的makespan
        int finalMakespan = optimizedResults.stream().mapToInt(r -> r.finishTime).max().orElse(0);
        double improvement = initialMakespan > 0 ? ((initialMakespan - finalMakespan) * 100.0 / initialMakespan) : 0;

        // 计算总执行时间
        double totalTime = initialSchedulingTime + localSearchTime;

        if (Parameter.DEBUG) {
            System.out.println("Local search time: " + localSearchTime + " s");
            System.out.println("Final makespan: " + finalMakespan);
            System.out.println("Improvement: " + String.format("%.2f%%", improvement));
            System.out.println("Total execution time: " + totalTime + " s");
            System.out.println("Final schedule size: " + optimizedResults.size());
        }

        // 保存结果
        if (outputPath.equals("-1"))
            outputPath = path.replace(".json", "_" + finalMakespan + "_output.json").replace("data", "output");

        JsonSaver.saveResult(optimizedResults, outputPath, graph);
        return finalMakespan;
    }
//
//    public static void solveAndOpt() {
////        String path = "antopt_ret/gantt_before_ReorderPassAntOPTDataAnalyseN100R0.4";
//        String path = "tp2_gantt_before_SyncTensorsGraph.33240_spmd";
//
//
//        int iterations = 5; // Default to 5 iterations
//        try {
//            // 第一步：生成初始解
//            System.out.println("正在生成初始解...");
//            DAGGraph graph = DAGGraphReader.readGraphFromJSON("data/" + path + ".json");
//
//            CommunicationEdgePreprocessing.createCommunicationNodes(graph);
//
//            System.out.println("输入节点数量: " + graph.nodes.size());
//            long startTime = System.nanoTime();
//
//            List<ScheduleResult> results = HybridScheduler_v6_7.scheduleDAG(graph);
//
//            long endTime = System.nanoTime();
//            double durationInSeconds = (endTime - startTime) / 1_000_000_000.0;
//            System.out.println("调度DAG执行时间: " + durationInSeconds + " s");
//
//            int totalExecutionTime = results.stream().mapToInt(r -> r.getFinishTime()).max().orElse(0);
//            System.out.println(totalExecutionTime + "\t --> useDynamicEFT: " + Parameter.useDynamicEFT +
//                    "\t priorityType: " + Parameter.priorityType);
//            System.out.println("输出节点数量: " + results.size());
//            String outputPath = "output/" + path + "_" + totalExecutionTime + "_output.json";
//            List<ScheduleResult> _results = JsonSaver.saveResult(results, outputPath, graph);
//
//            // 计算初始内存配置文件
////            graph = DAGGraphReader.readGraphFromJSON("data/" + path + ".json");
//
//            System.out.println("初始调度内存配置文件:");
//            DAGMemoryOptimizer.MemoryProfile initialProfile = DAGMemoryOptimizer.calculateMemoryUsage(graph, results);
//            DAGMemoryOptimizer.printMemoryProfile(initialProfile);
//
//
//            // 通过多次迭代优化内存使用
//            System.out.println("\n正在使用SearchSolution优化内存使用，最多 " + iterations + " 次迭代...");
//            List<ScheduleResult> optimizedResults = DAGMemoryOptimizer.iterativeOptimize(graph, results, iterations);
////            List<ScheduleResult> optimizedResults = DAGMemoryOptimizer.iterativeOptimizeWithPeakNodeConstraint(graph, results, iterations);
//
//
//            // 计算优化后的内存配置文件
//            System.out.println("\n优化后的调度内存配置文件:");
//            DAGMemoryOptimizer.MemoryProfile optimizedProfile = DAGMemoryOptimizer.calculateMemoryUsage(graph, optimizedResults);
//            DAGMemoryOptimizer.printMemoryProfile(optimizedProfile);
//
//            // 内存节省
//            double savings = initialProfile.maxMemory - optimizedProfile.maxMemory;
//            double percentSavings = (savings / initialProfile.maxMemory) * 100;
//            System.out.println("\n内存节省: " + savings + " (" + String.format("%.2f", percentSavings) + "%)");
//
//            // Makespan影响
//            int initialMakespan = DAGMemoryOptimizer.getScheduleMakespan(results);
//            int optimizedMakespan = DAGMemoryOptimizer.getScheduleMakespan(optimizedResults);
//            int makespanIncrease = optimizedMakespan - initialMakespan;
//            double percentIncrease = ((double) makespanIncrease / initialMakespan) * 100;
//            System.out.println("初始makespan: " + initialMakespan);
//            System.out.println("优化后makespan: " + optimizedMakespan);
//            System.out.println("Makespan增加: " + makespanIncrease + " (" +
//                    String.format("%.2f", percentIncrease) + "%)");
//
//
//            // 使用JsonSaver将优化后的调度写入文件
//            String optimizedOutputPath = "output/" + path + "_" + optimizedMakespan + "_opt_output.json";
//
//            JsonSaver.saveResult(optimizedResults, optimizedOutputPath, graph);
//
//            System.out.println("\n优化后的调度已写入: " + optimizedOutputPath);
//
//
//        } catch (Exception e) {
//            System.err.println("执行过程中发生错误: " + e.getMessage());
//            e.printStackTrace();
//        }
//    }
}
