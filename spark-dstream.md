#### RDD 
RDD（Resilient Distributed Dataset）：弹性分布式数据集

对RDD的操作分为transformation和action两类，真正的作业提交运行发生在action之后，调用action之后会将对原始输入数据的所有transformation操作封装成作业并向集群提交运行。这个过程大致可以如下描述：
* 由DAGScheduler 对RDD之间的依赖性进行分析，通过DAG来分析各个RDD之间的转换依赖关系
* 根据DAGScheduler分析得到的RDD依赖关系将Job划分成多个stage
* 每个stage会生成一个TaskSet并提交给TaskScheduler，调度权转交给TaskScheduler，由它来负责分发task到worker执行


RDD 依赖关系：Spark中RDD的粗粒度操作，每一次transformation都会生成一个新的RDD，这样就会建立RDD之间的前后依赖关系，在Spark中，依赖关系被定义为两种类型，分别是窄依赖和宽依赖
* 窄依赖，父RDD的分区最多只会被子RDD的一个分区使用
* 宽依赖，父RDD的一个分区会被子RDD的多个分区使用

#### DStream
Discretized Stream or DStream 是 Spark Streaming 提供的基本抽象.DStream 是在RDD的基础上，做了一层封装。通过源码可以看一下它的结构。

    @transient private[streaming] var generatedRDDs = new HashMap[Time, RDD[T]]()
    def compute(validTime: Time): Option[RDD[T]]

可以看出来一个DStream 里边有多个RDD，但是每个Batch只生成一个RDD--[Time, RDD[T]]

类似于RDD，DStream也可以分为transformation和action 操作。

| 一个普通标题 | 一个普通标题 | 一个普通标题 |
| 短文本 | 中等文本 | 稍微长一点的文本 |
| 稍微长一点的文本 | 短文本 | 中等文本 |

