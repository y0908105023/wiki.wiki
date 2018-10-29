#### DAGScheduler 概括  
 DAGScheduler 实现了面向DAG的高层次调度，即将DAG中的各个RDD划分到不同的Stage。DAGScheduler 可以通过计算将DAG中的一系列RDD划分到不同的Stage，然后构建这些Stage之间的关系，最后将每个Stage安装Partition切分为多个Task，并以Task集合（TaskSet）的形式提交给底层的TaskScheduler。

   所有的组件都通过DAGScheduler 投递DAGSchedulerEvent 来使用DAGScheduler。DAGScheduler 内部的DAGSchedulerEventProcessLoop 将处理这些DAGScheduler-Event，并调用DAGScheduler 的不同方法。JobListener 用于对作业中每个Task 执行成功或失败进行监听，JobWaiter 实现了JobListener 并最终确定作业的成功与失败。

#### DAGScheduler 与 Job 的提交


