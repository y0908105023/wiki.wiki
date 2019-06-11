```
本文基于spark 2.2.1：
```
[TOC]
## RDD 与 DStream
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

| Transformation | Meaning | return DStream |
|-|-|-|
| map(func) | 返回一个新的分布式数据集，将数据源的每一个元素传递给函数 func映射组成。 | MappedDStream |
| filter(func) | 返回一个新的数据集，从数据源中选中一些元素通过函数 func 返回 true。 | FilteredDStream |
| flatMap(func) | 类似于 map，但是每个输入项能被映射成多个输出项(所以 func 必须返回一个 Seq，而不是单个 item)。| FlatMappedDStream|
|mapPartitions(func) |类似于 map，但是分别运行在 RDD 的每个分区上，所以 func 的类型必须是 Iterator<T> => Iterator<U> 当运行在类型为 T 的 RDD 上。 | MapPartitionedDStream|
| reduceByKey(func, [numTasks])| 当在一个由(K,V)对组成的DStream上调用这个算子，返回一个新的由(K,V)对组成的DStream，每一个key的值均由给定的reduce函数聚集起来。注意：在默认情况下，这个算子利用了Spark默认的并发任务数去分组。你可以用numTasks参数设置不同的任务数| ShuffledDStream|
|transform(func) | 通过对源DStream的每个RDD应用RDD-to-RDD函数，创建一个新的DStream。这个可以在DStream中的任何RDD操作中使用| TransformedDStream|

|Action|Meaning|
|-|-|
|print()|Prints the first ten elements of every batch of data in a DStream on the driver node running the streaming application.|
|saveAsTextFiles(prefix, [suffix])|Save this DStream's contents as text files. The file name at each batch interval is generated based on prefix and suffix: "prefix-TIME_IN_MS[.suffix]".|
|saveAsObjectFiles(prefix, [suffix])|Save this DStream's contents as SequenceFiles of serialized Java objects. The file name at each batch interval is generated based on prefix and suffix: "prefix-TIME_IN_MS[.suffix]". |
|foreachRDD(func)|The most generic output operator that applies a function, func, to each RDD generated from the stream. This function should push the data in each RDD to an external system, such as saving the RDD to files, or writing it over the network to a database. Note that the function func is executed in the driver process running the streaming application, and will usually have RDD actions in it that will force the computation of the streaming RDDs.|

## DStream与 DStreamGraph
DStream类似于RDD，可以认为是一堆数据集。通过对数据集做transformation，转换为其他的DStream，如下图：
![](https://github.com/lw-lin/CoolplaySpark/blob/master/Spark%20Streaming%20%E6%BA%90%E7%A0%81%E8%A7%A3%E6%9E%90%E7%B3%BB%E5%88%97/1.imgs/010.png)

    DStream      的全限定名是：org.apache.spark.streaming.dstream.DStream
    DStreamGraph 的全限定名是：org.apache.spark.streaming.DStreamGraph

这个整个的DStream 构成了一个DAG 图，被统称为DStreamGraph。DStreamGraph 主要是管理DStream，生成job。

DStream 是懒加载的，类似于RDD。action最终触发生成DStream，源码如下（以foreachRDD为例子）：

``` scala
  // 1、register() 注册
  private def foreachRDD(
      foreachFunc: (RDD[T], Time) => Unit,
      displayInnerRDDOps: Boolean): Unit = {
    new ForEachDStream(this,
      context.sparkContext.clean(foreachFunc, false), displayInnerRDDOps).register()
  }

  // 2、注册到outputStream
  private[streaming] def register(): DStream[T] = {
    ssc.graph.addOutputStream(this)
    this
  }

  // 3、根据outputStream 生成job
  def generateJobs(time: Time): Seq[Job] = {
    logDebug("Generating jobs for time " + time)
    val jobs = this.synchronized {
      outputStreams.flatMap { outputStream =>
        val jobOption = outputStream.generateJob(time)
        jobOption.foreach(_.setCallSite(outputStream.creationSite))
        jobOption
      }
    }
    logDebug("Generated " + jobs.length + " jobs for time " + time)
    jobs
  }
```


