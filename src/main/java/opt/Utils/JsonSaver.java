package opt.Utils;

import opt.Common.DAGGraph;
import opt.Common.ScheduleResult;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;

import java.io.FileWriter;
import java.io.IOException;
import java.util.List;

public class JsonSaver {

    /**
     * 将 ScheduleResult 列表保存为指定格式的 JSON 文件。
     *
     * @param results    ScheduleResult 对象的列表
     * @param outputPath 输出文件的路径
     */
    public static void saveResult(List<ScheduleResult> results, String outputPath, DAGGraph graph) {
        // 创建根 JSON 对象
        JSONObject root = new JSONObject();

        // 创建 "nodes" JSON 数组
        JSONArray nodesArray = new JSONArray();

        // 遍历 results 列表并填充 nodes 数组
        for (ScheduleResult result : results) {

            if(graph.mergedCommunicationNodes.contains(result.name) )
            {
                String[] info = result.name.split("#");
                JSONObject node = new JSONObject();

                node.put("typename", result.getTypename());
                node.put("name", info[0]);
                node.put("uuid", result.getUuid().split("_")[0]);
                node.put("startTime", result.getStartTime());
                node.put("endTime", result.getStartTime() + Integer.parseInt(info[2]));
                nodesArray.add(node);

                JSONObject node1 = new JSONObject();

                node1.put("typename", result.getTypename());
                node1.put("name", info[1]);
                node1.put("uuid", result.getUuid().split("_")[1]);
                node1.put("startTime", result.getFinishTime() - Integer.parseInt(info[3]));
                node1.put("endTime", result.getFinishTime());
                nodesArray.add(node1);

            }

            else {

                JSONObject node = new JSONObject();

                node.put("typename", result.getTypename());
                node.put("name", result.getName());
                node.put("uuid", result.getUuid());
                node.put("startTime", result.getStartTime());
                node.put("endTime", result.getFinishTime());
                nodesArray.add(node);

            }
        }


        // 将 nodes 数组添加到根对象
        root.put("nodes", nodesArray);

        // 将 JSON 对象写入指定的输出文件
        try (FileWriter fileWriter = new FileWriter(outputPath)) {
            // 使用 PrettyFormat 格式化输出
            String jsonString = root.toJSONString();
            fileWriter.write(jsonString);
        } catch (IOException e) {
            System.err.println("保存 JSON 文件时发生错误: " + e.getMessage());
            e.printStackTrace();
        }
    }
}
