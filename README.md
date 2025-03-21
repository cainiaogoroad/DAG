求解DAG图最短执行时间，将不能同时执行的communication_edge看作是一个节点，
一共有三种类型的节点，同一时间每种节点只能执行一个，边可以同时执行。

topsort + 节点选择规则 [链接](readme/topsort.md) 优先调度最早开始 + 考虑communication_edge选择

topsort + 最长路径节点优先 [链接](readme/topsort+longestpath.md) 优先调度最长路径节点 + 优先调度最早开始 + 考虑communication_edge选择

gurobi [链接](readme/gurobi.md)

ortools 见 DAG_ortools文件夹，ortools java环境配不出来，用python写的 [链接](DAG_ortools/README.md)

graph 的 edge 存在错误，对其进行错误检测，详见 DAGGraph.updateEdgeTypes

HEFT [链接](readme/HEFT.md) 优先调度上行等级高(HEFT)的节点

EFT[链接](readme/EFT.md) 优先调度最早完成时间(EFT)的节点

HEFT+EFT [链接](readme/HEFT+EFT.md) priority = HEFT - EFT (这里的EFT考虑了当前资源的可用性来计算)

HybridScheduler_v0 communication_edge EFT = EFT + 下一个节点cost

HybridScheduler_v1 communication_edge的EFT = 下一个节点EFT (预先计算了所有任务的EFT) 更合理

HybridScheduler_v2 cost为0的节点不考虑类型执行冲突

HybridScheduler_v3 = v0 + v1 通过useDynamicEFT进行选择

HybridScheduler_v4 = v2 + v3 通过useDynamicEFT进行选择 以及 cost为0的节点不考虑类型执行冲突


| Scheduler               | demo       | debug_demo | llama_7b    | gantt    |
|-------------------------|------------|------------|-------------|----------|
| 文档                      | 39         | 5352       | 1691894     | 964923   |
| gurobi                  | 39         | ---        | ---         | ---       | 
| ortools                 | 39         | ---        | ---         | ---       |
| topsort                 | 39         | 5142       | 1427217     | 1085773   |
| longestpath             | 39         | 5140       | 1421029     | 1085631   |
| HEFT                    | 42         | 4962       | 1523838     | 990490    |
| EFT                     | 39         | 5297       | 1417589     | 1150066   |
| HEFT+EFT                | 40         | 4939       | 1437059     | 964636    |
| Hybrid_v0               | 40         | 4939       | 1437059     | 964636    |
| Hybrid_v1               | 40         | 4952       | 1358021     | 968504    |
| 以下修改为cost为0的节点不考虑类型执行冲突 |
| Hybrid_v2(HEFT)         | 42         | 4994       | 1530197     | 984686    |
| Hybrid_v2(EFT)          | 39         | 5341       | 1431051     | 1106643   |
| Hybrid_v2               | 42         | 4952       | 1358251     | 964611    |


HybridScheduler_v4_3 仅考虑DAG

HybridScheduler_v5 加入内存限制

HybridScheduler_v5_6 结果正确，保留dynamicEFT

HybridScheduler_v5_7 dynamicEFT = true

HybridScheduler_v5_8 一次执行多个调度，不break，和5_7结果应该是一样的

6_1 tree search topK 并行

6_2 数组模拟6_1

6_5 topK + depth

6_6 test

6_7 修改6_5 逻辑bug，不能在调度后立刻修改后继节点入度(有效)，优先级一样优先选择出度大的节点（无效）

问题描述：

Neural Network的模型的训练任务可以通过抽象的⽅式(例如StableHLO规范)构建出⼀个DAG图：这个图的节点 Vertex 会有两种不同的类型，计算节点与通讯节点（普通通讯节点和async通讯节点）。 节点与节点之间会通过有向边 Edge 来连接，这个边确定了节点和节点在执⾏上的依赖关系。每⼀个节 点都有⼀个计算耗时以及内存资源的占⽤，并且边也会有⼀个耗时，即边是有权重的。
这个DAG除了在⽗⼦节点的依赖关系需要满⾜以外，还需要满⾜以下两种约束：
● 同类型的节点不能同时执⾏，但不同类型的执⾏时间可重 叠，
● 计算节点到计算节点的边或计算到通讯的边可以重叠，但是，通 讯到通讯的边执⾏时间不能重叠
给定一个dag图graph，其中包含nodes和edges，需要给出dag图的调度顺序，目标是最小化整个dag图调度完成时间
nodes中有typename，cost，space cost属性，在调度时相同typename的节点在同一时间只能执行一个，typename的种类有多个,cost是节点执行需要的时间，space cost是节点在执行时占用的资源，节点的内存在后继节点全部执行完之后才能释放 
cost为0的节点没有执行限制，只要入度为0就可以立刻调度，不需要考虑执行时间和内存占用
edge分为communication和其他，communication edge不能同时执行，其他类型的edge可以同时执行，edge的cost也会算入执行时间，communication edge的start time需要等于from node的end time，end time需要等于to node的start time


## prompt

对于一个dag问题的调度，我已经获得了一个可行解，我希望通过local search降低整个解的内存消耗，即使这样会导致最终的makespan增加

给定inputPath，json文件内容如下

{
"nodes": [
{ "uuid": "0","typename": "compute", "name": "0", "cost": 10, "space_cost": 5 },
{ "uuid": "1","typename": "compute", "name": "1", "cost": 9 , "space_cost": 5 },
{ "uuid": "2","typename": "communication", "name": "2", "cost": 4, "space_cost": 5 },
{ "uuid": "21","typename": "communication", "name": "21", "cost": 4, "space_cost": 5 },
{ "uuid": "3","typename": "communication", "name": "3", "cost": 4, "space_cost": 5 },
{ "uuid": "4","typename": "communication", "name": "4", "cost": 4, "space_cost": 5 },
{ "uuid": "5","typename": "compute", "name": "5", "cost": 10 , "space_cost": 5 }],
"edges": [
{ "from": "0", "to": "1", "typename": "compute", "cost": 1 },
{ "from": "0", "to": "2", "typename": "compute", "cost": 1 },
{ "from": "0", "to": "21", "typename": "compute", "cost": 1 },
{ "from": "1", "to": "5", "typename": "compute", "cost": 3 },
{ "from": "2", "to": "3", "typename": "communication", "cost": 3 },
{ "from": "21", "to": "4", "typename": "communication", "cost": 2 },
{ "from": "3", "to": "5", "typename": "compute", "cost": 2 },
{ "from": "4", "to": "5", "typename": "compute", "cost": 1 }]
}
其中包含了节点的边依赖关系和节点的运行时间cost，和节点的内存占用space cost

还给出outputPath，内容如下
{"nodes":[
{"name":"0","startTime":0,"endTime":10,"uuid":"0","typename":"compute"},
{"name":"1","startTime":11,"endTime":20,"uuid":"1","typename":"compute"},
{"name":"2","startTime":11,"endTime":15,"uuid":"2","typename":"communication"},
{"name":"3","startTime":18,"endTime":22,"uuid":"3","typename":"communication"},
{"name":"21","startTime":22,"endTime":26,"uuid":"21","typename":"communication"},
{"name":"4","startTime":28,"endTime":32,"uuid":"4","typename":"communication"},
{"name":"5","startTime":33,"endTime":43,"uuid":"5","typename":"compute"}
]}

这是一个可行解，包含了节点的调度顺序，

你需要从path中读入两个json文件，然后对输入的解进行内存统计，计算内存占用和时间的关系，这里的内存占用比较特殊，
一个节点从开始执行就占用对应的space cost，在他的后继节点全部执行完之后才可以释放，
在统计过程中找出全局的内存曲线的最高峰对应的是哪个节点，标记为节点T，

然后从T开始寻找所有可以插入到T之前且不违反依赖约束的节点，然后将这些节点分别插入到T之前，
然后从T的执行时刻开始，所有的节点都向后移动T由于其他节点插入导致的后移时间，记录内存变化，选择内存降低最大的结果
给出java代码

cost为0的节点不用考虑

内存计算参考下面代码逻辑



实现SearchSolution和List<ScheduleResult> results直接的转换，results是按照starttime排序的，SearchSolution的key是typename，从SearchSolution转换到List<ScheduleResult> results时需要考虑daggraph中边的依赖关系，边的cost以及节点的cost，也就是进行一次拓扑排序



将toScheduleResults和toSearchSolution放到DAGMemoryOptimizer中，toScheduleResults同时按照DAGMemoryOptimizer的逻辑计算内存使用，返回MemoryProfile，
修改DAGMemoryOptimizer的逻辑，找到peaknode的前驱的最晚结束时间T1，后继的最早开始时间T2，然后在SearchSolution的peaknode对应的type的list中找到第一个开始时间大于T1的点和最后一个结束时间小于T2 的点，
然后将peaknode依次插入这些位置，对searchsolution复制后修改，然后计算内存使用，将当前解记录为内存使用最小的解，再继续迭代。



对下面代码进行修改，在toScheduleResults中，需要严格根据SearchSolution的list调度，如果无法调度，则直接返回空的result，maxMemory设置为max double，修改代码



修改DAGMemoryOptimizer的逻辑，先根据已有的调度结果找到peakNode，同时转换得到searchSolution，但是不对peaknode做localsearch，
而是再次根据searchSolution构造一个新的 List<ScheduleResult>，对构造函数toScheduleResults进行修改，在peaknode执行时，其他类型的节点
也不能执行，也就是peaknode的执行与任何节点冲突，不管是不是同一个类型，然后不断迭代，每次都找到peaknode，然后在构造的时候禁止
任何节点和peaknode并行，注意，每次的peaknode需要保存，上一次迭代的peaknode在下一个循环也是和其他节点冲突的，循环的结束条件是迭代次数
达到 根据给定输入iteration。


考虑节点的入度
tree search 考虑内存使用
simulate 评价条件


有一个distanceToNodesMap.txt， 格式如下
1 = [217597, 435077_435078]
2 = [418937]
3 = [418917]
4 = [419131, 354738]
5 = [269873]
6 = [155297, 155299]
7 = [155296, 155298]
8 = [217581, 217587, 435073_435074, 435075_435076]
9 = [419044, 419043]
10 = [248915]
11 = [155295]
12 = [155294]
13 = [217574, 435071_435072]
14 = [180298, 419130]
15 = [419108]
有一个heft.txt 是distanceToNodesMap的valuelist中的node对应的heft，格式如下
380946=84.0
375598=355.0
239655=348.0
422430=35318.0
379954=84.0
446400=141109.0
354658=12477.0
有一个eft.txt 是distanceToNodesMap的valuelist中的node对应的eft，格式如下380946=128267
375598=124895
239655=262654
422430=261324
379954=128269
446400=1139

计算distanceToNodesMap中每一个value的list里面的值对应的heft的方差和eft的方差，然后绘制折线图，画在一张图上，横轴为distanceToNodesMap的key，
折线图一共三条，第一条是对应的value的list的size，第二条是对应的list的heft的方差，第三条是list的eft的方差