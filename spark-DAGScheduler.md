#### DAGScheduler 概括  
 DAGScheduler 实现了面向DAG的高层次调度，即将DAG中的各个RDD划分到不同的Stage。DAGScheduler 可以通过计算将DAG中的一系列RDD划分到不同的Stage，然后构建这些Stage之间的关系，最后将每个Stage安装Partition切分为多个Task，并以Task集合（TaskSet）的形式提交给底层的TaskScheduler。

   所有的组件都通过DAGScheduler 投递DAGSchedulerEvent 来使用DAGScheduler。DAGScheduler 内部的DAGSchedulerEventProcessLoop 将处理这些DAGScheduler-Event，并调用DAGScheduler 的不同方法。JobListener 用于对作业中每个Task 执行成功或失败进行监听，JobWaiter 实现了JobListener 并最终确定作业的成功与失败。

#### DAGScheduler 与 Job 的提交
###### DAGScheduler 提交Job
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
DAGScheduler 的submitJob方法用于提交Job，实现代码如下：
``` scala
  def submitJob[T, U](
      rdd: RDD[T],
      func: (TaskContext, Iterator[T]) => U,
      partitions: Seq[Int],
      callSite: CallSite,
      resultHandler: (Int, U) => Unit,
      properties: Properties): JobWaiter[U] = {
    // Check to make sure we are not launching a task on a partition that does not exist.
    val maxPartitions = rdd.partitions.length
    partitions.find(p => p >= maxPartitions || p < 0).foreach { p =>
      throw new IllegalArgumentException(
        "Attempting to access a non-existent partition: " + p + ". " +
          "Total number of partitions: " + maxPartitions)
    }

    val jobId = nextJobId.getAndIncrement()
    if (partitions.size == 0) {
      // Return immediately if the job is running 0 tasks
      return new JobWaiter[U](this, jobId, 0, resultHandler)
    }

    assert(partitions.size > 0)
    val func2 = func.asInstanceOf[(TaskContext, Iterator[_]) => _]
    val waiter = new JobWaiter(this, jobId, partitions.size, resultHandler)
    eventProcessLoop.post(JobSubmitted(
      jobId, rdd, func2, partitions.toArray, callSite, waiter,
      SerializationUtils.clone(properties)))
    waiter
  }
```
分为以下几个步骤：
* 1、调用RDD的partitions 方法来获取当前Job的最大分区数maxPartitions。如果检查到有不存在的分区，那么抛出IllegalArgumentException
* 2、生成下一个Job的jobid
* 3、如果Job的分区数为0，则创建一个totalTasks属性为0的JobWaiter并返回。根据JobWaiter的实现，JobWaiter中的jobPromise将被设置为Success
* 4、如果Job的分区数大于0，则创建真正等待Job执行完成的JobWaiter
* 5、向eventProcessLoop(DAGSchedulerEventProcessLoop)发送JobSubmitted 时间
* 6、返回JobWaiter
###### DAGScheduler 处理Job 提交
上面发送的JobSubmitted 事件，将调用DAGScheduler 的handleJobSubmitted方法。实现如下：
``` scala
  private[scheduler] def handleJobSubmitted(jobId: Int,
      finalRDD: RDD[_],
      func: (TaskContext, Iterator[_]) => _,
      partitions: Array[Int],
      callSite: CallSite,
      listener: JobListener,
      properties: Properties) {
    var finalStage: ResultStage = null
    try {
      // New stage creation may throw an exception if, for example, jobs are run on a
      // HadoopRDD whose underlying HDFS files have been deleted.
      finalStage = createResultStage(finalRDD, func, partitions, jobId, callSite)
    } catch {
      case e: Exception =>
        logWarning("Creating new stage failed due to exception - job: " + jobId, e)
        listener.jobFailed(e)
        return
    }

    val job = new ActiveJob(jobId, finalStage, callSite, listener, properties)
    clearCacheLocs()
    logInfo("Got job %s (%s) with %d output partitions".format(
      job.jobId, callSite.shortForm, partitions.length))
    logInfo("Final stage: " + finalStage + " (" + finalStage.name + ")")
    logInfo("Parents of final stage: " + finalStage.parents)
    logInfo("Missing parents: " + getMissingParentStages(finalStage))

    val jobSubmissionTime = clock.getTimeMillis()
    jobIdToActiveJob(jobId) = job
    activeJobs += job
    finalStage.setActiveJob(job)
    val stageIds = jobIdToStageIds(jobId).toArray
    val stageInfos = stageIds.flatMap(id => stageIdToStage.get(id).map(_.latestInfo))
    listenerBus.post(
      SparkListenerJobStart(job.jobId, jobSubmissionTime, stageInfos, properties))
    submitStage(finalStage)
  }
```
handleJobSubmitted的执行过程如下：
* 1、调用createResultStage方法创建ResultStage。创建Stage的过程可能发生异常(比如运行在HadoopRDD上的任务所依赖的底层HDFS文件被删除了)，当异常发生时需要主动调用JobWaiter的jobFailed方法。createResultStage方法在创建ResultStage的过程中会引起创建Stage的连锁反应，Job与这些Stage的关系将被放入JobIdToStageIds中。
* 2、创建ActiveJob
* 3、调用clearCacheLocs方法清空cacheLocs
* 4、生成Job提交的时间
* 5、将jobId 与刚创建的ActiveJob之间的对应关系放入jobIdToActiveJob
* 6、把刚创建的ActiveJob放入到activeJobs集合中
* 7、获取当前Job的所有Stage对应的StageInfo
* 8、向LiveListenerBus投递SparkListenerJobStart 事件
* 9、调用submitStage