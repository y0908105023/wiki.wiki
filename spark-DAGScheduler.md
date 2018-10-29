#### DAGScheduler 概括  
 DAGScheduler 实现了面向DAG的高层次调度，即将DAG中的各个RDD划分到不同的Stage。DAGScheduler 可以通过计算将DAG中的一系列RDD划分到不同的Stage，然后构建这些Stage之间的关系，最后将每个Stage安装Partition切分为多个Task，并以Task集合（TaskSet）的形式提交给底层的TaskScheduler。

   所有的组件都通过DAGScheduler 投递DAGSchedulerEvent 来使用DAGScheduler。DAGScheduler 内部的DAGSchedulerEventProcessLoop 将处理这些DAGScheduler-Event，并调用DAGScheduler 的不同方法。JobListener 用于对作业中每个Task 执行成功或失败进行监听，JobWaiter 实现了JobListener 并最终确定作业的成功与失败。

#### DAGScheduler 与 Job 的提交
   用户提交的任务，DStream 会根据时间生成一系列的RDD， 然后才交给DAGScheduler 处理。DAGScheduler 的runJob 方法是调用入口。源码如下图：
``` scala
  def runJob[T, U](
      rdd: RDD[T],
      func: (TaskContext, Iterator[T]) => U,
      partitions: Seq[Int],
      callSite: CallSite,
      resultHandler: (Int, U) => Unit,
      properties: Properties): Unit = {
    val start = System.nanoTime
    val waiter = submitJob(rdd, func, partitions, callSite, resultHandler, properties)
    ThreadUtils.awaitReady(waiter.completionFuture, Duration.Inf)
    waiter.completionFuture.value.get match {
      case scala.util.Success(_) =>
        logInfo("Job %d finished: %s, took %f s".format* 
          (waiter.jobId, callSite.shortForm, (System.nanoTime - start) / 1e9))
      case scala.util.Failure(exception) =>
        logInfo("Job %d failed: %s, took %f s".format
          (waiter.jobId, callSite.shortForm, (System.nanoTime - start) / 1e9))
        // SPARK-8644: Include user stack trace in exceptions coming from DAGScheduler.
        val callerStackTrace = Thread.currentThread().getStackTrace.tail
        exception.setStackTrace(exception.getStackTrace ++ callerStackTrace)
        throw exception
    }
  }
```
分为以下几个步骤：
* JobGenerator 根据定时器timer，调用graph.generateJobs(time)
* graph 具体到每一个output DStream 生成Job
* DStream 生成一系列RDD，交给DAGScheduler 
* 调用DAGScheduler 的submitJob 方法提交Job。执行Job的过程是异步的，因此submitJob 方法将立即返回JobWaiter 对象。
* 利用JobWaiter 等待Job 处理完毕。如果Job 执行成功，打印日志。失败，则抛出异常。
