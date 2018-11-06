```
本文基于spark 2.2.1：

  集群管理是yarn，启动模式为yarn cluster。主要介绍Streaming 方式的checkpoint
```
#### 触发条件
* 1：一个batch完成之后
``` scala
   private def clearMetadata(time: Time) {
    ssc.graph.clearMetadata(time)

    // If checkpointing is enabled, then checkpoint,
    // else mark batch to be fully processed
    if (shouldCheckpoint) {
      eventLoop.post(DoCheckpoint(time, clearCheckpointDataLater = true))
    } else {
      // If checkpointing is not enabled, then delete metadata information about
      // received blocks (block data not saved in any case). Otherwise, wait for
      // checkpointing of this batch to complete.
      val maxRememberDuration = graph.getMaxInputStreamRememberDuration()
      jobScheduler.receiverTracker.cleanupOldBlocksAndBatches(time - maxRememberDuration)
      jobScheduler.inputInfoTracker.cleanup(time - maxRememberDuration)
      markBatchFullyProcessed(time)
    }
  }
```
* 2：刚生成完一个batch
``` scala
  private def generateJobs(time: Time) {
    // Checkpoint all RDDs marked for checkpointing to ensure their lineages are
    // truncated periodically. Otherwise, we may run into stack overflows (SPARK-6847).
    ssc.sparkContext.setLocalProperty(RDD.CHECKPOINT_ALL_MARKED_ANCESTORS, "true")
    Try {
      jobScheduler.receiverTracker.allocateBlocksToBatch(time) // allocate received blocks to batch
      graph.generateJobs(time) // generate jobs using allocated block
    } match {
      case Success(jobs) =>
        val streamIdToInputInfos = jobScheduler.inputInfoTracker.getInfo(time)
        jobScheduler.submitJobSet(JobSet(time, jobs, streamIdToInputInfos))
      case Failure(e) =>
        jobScheduler.reportError("Error generating jobs for time " + time, e)
        PythonDStream.stopStreamingContextIfPythonProcessIsDead(e)
    }
    eventLoop.post(DoCheckpoint(time, clearCheckpointDataLater = false))
  }
```

#### 什么时候需要使用checkpoint
* 1、使用了状态的转换操作
* 2、要保证可以从driver 失败中进行恢复

#### 如何启用
``` scala
  valcheckpointDir = "hdfs://hdfs-cluster/user/spark/chkdir01"
  def createContext():StreamingContext= {
    val conf = new SparkConf().setAppName("Driver Checkpoint").setMaster("local[*]")
    val ssc = new StreamingContext(conf,Seconds(2))
    val hostname = "hadoop-all-01"
    val port= 9999;
    val lines = ssc.socketTextStream(hostname,port)
    ssc.checkpoint(checkpointDir)
    ssc
  }
  val context = StreamingContext.getOrCreate(checkpointDir,createContext)
  context.start()
  context.awaitTermination()
```
#### 写入checkpoint源码流程
源码如下：
``` scala
  private def doCheckpoint(time: Time, clearCheckpointDataLater: Boolean) {
    if (shouldCheckpoint && (time - graph.zeroTime).isMultipleOf(ssc.checkpointDuration)) {
      logInfo("Checkpointing graph for time " + time)
      ssc.graph.updateCheckpointData(time)
      checkpointWriter.write(new Checkpoint(ssc, time), clearCheckpointDataLater)
    } else if (clearCheckpointDataLater) {
      markBatchFullyProcessed(time)
    }
  }
```
主要分为以下三个步骤：
* 1、从上面看出，首先判断是否启用checkpoint(shouldCheckpoint),以及当前批次时间减去开始时间是否是checkpointDuration的整数倍((time - graph.zeroTime).isMultipleOf(ssc.checkpointDuration))，如果都满足，才会接着向下执行
* 2、先更新checkpointData --- ssc.graph.updateCheckpointData(time)
* 3、把checkpoint对象写入到文件中  --- checkpointWriter.write(new Checkpoint(ssc, time), clearCheckpointDataLater)

#### Checkpoint 对象
``` scala
private[streaming]
class Checkpoint(ssc: StreamingContext, val checkpointTime: Time)
  extends Logging with Serializable {
  val master = ssc.sc.master
  val framework = ssc.sc.appName
  val jars = ssc.sc.jars
  val graph = ssc.graph
  val checkpointDir = ssc.checkpointDir
  val checkpointDuration = ssc.checkpointDuration
  val pendingTimes = ssc.scheduler.getPendingTimes().toArray
  val sparkConfPairs = ssc.conf.getAll
}
```
可以看出，Checkpoint对象里边有恢复driver需要的所有东西