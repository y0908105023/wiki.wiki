[TOC]

#### Checkpoint 对象简介
``` scala
// Checkpoint 主类
private[streaming]
 class Checkpoint(ssc: StreamingContext, val checkpointTime: Time)
  extends Logging with Serializable {
  // 应用的master是啥，yarn或者memos或者standalone
  val master = ssc.sc.master
  // 应用名称
  val framework = ssc.sc.appName
  // 依赖jar包
  val jars = ssc.sc.jars
  // DStreamGraph 对象
  val graph = ssc.graph
  // Checkpoint 目录路径
  val checkpointDir = ssc.checkpointDir
  val checkpointDuration = ssc.checkpointDuration
  // 已经提交尚未执行完的批次
  val pendingTimes = ssc.scheduler.getPendingTimes().toArray
  val sparkConfPairs = ssc.conf.getAll

  // 用来创建SparkConf对象
  def createSparkConf(): SparkConf = {}
  // 获取Checkpoint文件列表
  def getCheckpointFiles(checkpointDir: String, fsOption: Option[FileSystem] = None): Seq[Path] = {}
  // 序列号Checkpoint对象为二进制文件数组
  def serialize(checkpoint: Checkpoint, conf: SparkConf): Array[Byte] = {}
  // 反序列化二进制文件为Checkpoint 对象
  def deserialize(inputStream: InputStream, conf: SparkConf): Checkpoint = {}
}  

// 专用来写文件
private[streaming]
  class CheckpointWriter(
    jobGenerator: JobGenerator,
    conf: SparkConf,
    checkpointDir: String,
    hadoopConf: Configuration
  ) extends Logging {}
  
// 专用来读文件
private[streaming]
  object CheckpointReader extends Logging {}  
```

#### 触发条件

* 每一个batch刚生成完Job 信息，触发checkpoint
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
* 执行完一个批次，触发checkpoint
``` scala
def onBatchCompletion(time: Time) {
    eventLoop.post(ClearMetadata(time))
  }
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
#### checkpoint 相关的其他介绍

##### generatedRDDs
1. 初始化：这个是DStream类的一个类参数，存储的是DStream里边生成的RDD，在生成DStream的时候初始化
``` scala
@transient
private[streaming] var generatedRDDs = new HashMap[Time, RDD[T]]()
```
2. 加入对象：每次定时任务生成批次的时候，把新生成的RDD 放入到generatedRDDs
``` scala
private[streaming] final def getOrCompute(time: Time): Option[RDD[T]] = {
    // If RDD was already generated, then retrieve it from HashMap,
    // or else compute the RDD
    generatedRDDs.get(time).orElse {
      // Compute the RDD if time is valid (e.g. correct time in a sliding window)
      // of RDD generation, else generate nothing.
      if (isTimeValid(time)) {

        val rddOption = createRDDWithLocalProperties(time, displayInnerRDDOps = false) {
          // Disable checks for existing output directories in jobs launched by the streaming
          // scheduler, since we may need to write output to an existing directory during checkpoint
          // recovery; see SPARK-4835 for more details. We need to have this call here because
          // compute() might cause Spark jobs to be launched.
          SparkHadoopWriterUtils.disableOutputSpecValidation.withValue(true) {
            compute(time)
          }
        }

        rddOption.foreach { case newRDD =>
          // Register the generated RDD for caching and checkpointing
          if (storageLevel != StorageLevel.NONE) {
            newRDD.persist(storageLevel)
            logDebug(s"Persisting RDD ${newRDD.id} for time $time to $storageLevel")
          }
          if (checkpointDuration != null && (time - zeroTime).isMultipleOf(checkpointDuration)) {
            newRDD.checkpoint()
            logInfo(s"Marking RDD ${newRDD.id} for time $time for checkpointing")
          }
          generatedRDDs.put(time, newRDD)
        }
        rddOption
      } else {
        None
      }
    }
  }
```
3. 删除里边的RDD：每次批次完成胡，调用`clearMetadata`，里边会把历史的RDD删除，删除的判断条件是`generatedRDDs.filter(_._1 <= (time - rememberDuration))` 默认rememberDuration 时间与batch时间相同，也就是说，每次会删除上一个批次的RDD，最终只保留一个
``` scala
  private def clearMetadata(time: Time) {
    ssc.graph.clearMetadata(time)
  }
  
  private[streaming] def clearMetadata(time: Time) {
    val unpersistData = ssc.conf.getBoolean("spark.streaming.unpersist", true)
    val oldRDDs = generatedRDDs.filter(_._1 <= (time - rememberDuration))
    logDebug("Clearing references to old RDDs: [" +
      oldRDDs.map(x => s"${x._1} -> ${x._2.id}").mkString(", ") + "]")
    generatedRDDs --= oldRDDs.keys
    if (unpersistData) {
      logDebug(s"Unpersisting old RDDs: ${oldRDDs.values.map(_.id).mkString(", ")}")
      oldRDDs.values.foreach { rdd =>
        rdd.unpersist(false)
        // Explicitly remove blocks of BlockRDD
        rdd match {
          case b: BlockRDD[_] =>
            logInfo(s"Removing blocks of RDD $b of time $time")
            b.removeBlocks()
          case _ =>
        }
      }
    }
    logDebug(s"Cleared ${oldRDDs.size} RDDs that were older than " +
      s"${time - rememberDuration}: ${oldRDDs.keys.mkString(", ")}")
    dependencies.foreach(_.clearMetadata(time))
  }
```



#### 写checkpoint具体流程

1. 触发 `DoCheckpoint(time, clearCheckpointDataLater = true)`
2. `(shouldCheckpoint && (time - graph.zeroTime).isMultipleOf(ssc.checkpointDuration)` 根据当前批次时间是否是checkpointDuration 的整数倍，判断是否应该执行checkpoint
3. 如果是整数倍，调用`ssc.graph.updateCheckpointData(time)` 一次更新所有的outputStreams，注意：不同的DStream 对应不同的更新方法，如果以Kafka 为例子，他就是把DStream 对象的generatedRDDs 中的offsetRanges 写入到data中 --- 注：data就是Checkpoint基类DStreamCheckpointData的一个HashMap，存储的是RDD数据
``` scala
    def batchForTime: mutable.HashMap[Time, Array[(String, Int, Long, Long)]] = {
      data.asInstanceOf[mutable.HashMap[Time, Array[OffsetRange.OffsetRangeTuple]]]
    }

    override def update(time: Time): Unit = {
      batchForTime.clear()
      generatedRDDs.foreach { kv =>
        val a = kv._2.asInstanceOf[KafkaRDD[K, V]].offsetRanges.map(_.toTuple).toArray
        batchForTime += kv._1 -> a
      }
    }
```
4. 把更新后的整个Checkpoint 对象写入文件 `checkpointWriter.write(new Checkpoint(ssc, time), clearCheckpointDataLater)`，这个过程是异步的
``` scala
def write(checkpoint: Checkpoint, clearCheckpointDataLater: Boolean) {
    try {
      val bytes = Checkpoint.serialize(checkpoint, conf)
      // 下面这一步是异步操作，这是一个长度为1000的ThreadPoolExecutor 队列
      executor.execute(new CheckpointWriteHandler(
        checkpoint.checkpointTime, bytes, clearCheckpointDataLater))
      logInfo(s"Submitted checkpoint of time ${checkpoint.checkpointTime} to writer queue")
    } catch {
      case rej: RejectedExecutionException =>
        logError("Could not submit checkpoint task to the thread pool executor", rej)
    }
  }
  
private[streaming]
class Checkpoint(ssc: StreamingContext, val checkpointTime: Time)
  extends Logging with Serializable {
  val master = ssc.sc.master
  val framework = ssc.sc.appName
  val jars = ssc.sc.jars
  val graph = ssc.graph  // 更新步骤更新的这个对象
  val checkpointDir = ssc.checkpointDir
  val checkpointDuration = ssc.checkpointDuration
  val pendingTimes = ssc.scheduler.getPendingTimes().toArray
  val sparkConfPairs = ssc.conf.getAll
}  
```

##### 写文件过程细节

1. 获取上一次checkpoint 时间`latestCheckpointTime`，如果为空或者当前time大于上一次checkpoint 时间，修改上一次时间为当前时间 注意：如果是并发执行，上一个批次结束的checkpoint 完成的时候，后面的checkpoint已经全部完成，获取到的时间，是后面checkpoint的时间
``` scala
if (latestCheckpointTime == null || latestCheckpointTime <        checkpointTime) {
    latestCheckpointTime = checkpointTime
}
```
2. 根据`latestCheckpointTime` 生成文件名称checkpointFile、backupFile，注意只是文件名，还没有文件
![ba507466dc000d385d74a18fb09087fe.png](evernotecid://D9ABC011-39A2-4E21-B133-D1BDE6A6F78D/appyinxiangcom/7630558/ENResource/p134)
3. 删除临时文件temp，然后把checkpoint对象写入到temp文件
4. 如果checkpointFile 文件存在，重命名为backupFile
5. 把temp文件重命名为checkpointFile
6. 删除历史过期checkpoint文件
7. 清除当前批次的checkpoint data `jobGenerator.onCheckpointCompletion(checkpointTime, clearCheckpointDataLater)`

#### 从checkpoint 恢复
1. 任务通过`StreamingContext#getOrCreate` 启动，参数中有checkpointDir 路径
2. `Checkpoint#read`读取checkpointDir中所有目录，根据目录中的时间戳反序排列，保证时间最新的在最前边
``` scala
  def getCheckpointFiles(checkpointDir: String, fsOption: Option[FileSystem] = None): Seq[Path] = {

    def sortFunc(path1: Path, path2: Path): Boolean = {
      val (time1, bk1) = path1.getName match { case REGEX(x, y) => (x.toLong, !y.isEmpty) }
      val (time2, bk2) = path2.getName match { case REGEX(x, y) => (x.toLong, !y.isEmpty) }
      (time1 < time2) || (time1 == time2 && bk1)
    }

    val path = new Path(checkpointDir)
    val fs = fsOption.getOrElse(path.getFileSystem(SparkHadoopUtil.get.conf))
    try {
      val statuses = fs.listStatus(path)
      if (statuses != null) {
        val paths = statuses.map(_.getPath)
        val filtered = paths.filter(p => REGEX.findFirstIn(p.toString).nonEmpty)
        filtered.sortWith(sortFunc)
      } else {
        logWarning(s"Listing $path returned null")
        Seq.empty
      }
    } catch {
      case _: FileNotFoundException =>
        logWarning(s"Checkpoint directory $path does not exist")
        Seq.empty
    }
  }
```
3. 遍历第二步返回的数组，从第一个开始遍历(时间最新),如果反序列化成功，就返回，如果不成功，在使用第二新反序列化，依次类推
```scala
  def read(
      checkpointDir: String,
      conf: SparkConf,
      hadoopConf: Configuration,
      ignoreReadError: Boolean = false): Option[Checkpoint] = {
    val checkpointPath = new Path(checkpointDir)

    val fs = checkpointPath.getFileSystem(hadoopConf)

    // Try to find the checkpoint files
    val checkpointFiles = Checkpoint.getCheckpointFiles(checkpointDir, Some(fs)).reverse
    if (checkpointFiles.isEmpty) {
      return None
    }

    // Try to read the checkpoint files in the order
    logInfo(s"Checkpoint files found: ${checkpointFiles.mkString(",")}")
    var readError: Exception = null
    checkpointFiles.foreach { file =>
      logInfo(s"Attempting to load checkpoint from file $file")
      try {
        val fis = fs.open(file)
        val cp = Checkpoint.deserialize(fis, conf)
        logInfo(s"Checkpoint successfully loaded from file $file")
        logInfo(s"Checkpoint was generated at time ${cp.checkpointTime}")
        return Some(cp)
      } catch {
        case e: Exception =>
          readError = e
          logWarning(s"Error reading checkpoint from file $file", e)
      }
    }

    // If none of checkpoint files could be read, then throw exception
    if (!ignoreReadError) {
      throw new SparkException(
        s"Failed to read checkpoint from directory $checkpointPath", readError)
    }
    None
  }
```
4. 生成Checkpoint 对象后，通过Checkpoint 生成StreamingContext对象，这样ssc就创建成功了
``` scala
  def getOrCreate(
      checkpointPath: String,
      creatingFunc: () => StreamingContext,
      hadoopConf: Configuration = SparkHadoopUtil.get.conf,
      createOnError: Boolean = false
    ): StreamingContext = {
    val checkpointOption = CheckpointReader.read(
      checkpointPath, new SparkConf(), hadoopConf, createOnError)
    checkpointOption.map(new StreamingContext(null, _, null)).getOrElse(creatingFunc())
  }
```
5. ssc创建成功后，代码执行ssc.start()，在调用JobScheduler.start(),然后JobGenerator.start()，在JobGenerator 中，如果是从checkpoint恢复，是restart()。restart()会根据上一次checkpoint的时间，到当前时间，生成一大堆的历史批次。
``` scala
  def start(): Unit = synchronized {
    if (eventLoop != null) return // generator has already been started

    // Call checkpointWriter here to initialize it before eventLoop uses it to avoid a deadlock.
    // See SPARK-10125
    checkpointWriter

    eventLoop = new EventLoop[JobGeneratorEvent]("JobGenerator") {
      override protected def onReceive(event: JobGeneratorEvent): Unit = processEvent(event)

      override protected def onError(e: Throwable): Unit = {
        jobScheduler.reportError("Error in job generator", e)
      }
    }
    eventLoop.start()

    if (ssc.isCheckpointPresent) {
      // 如果是从checkpoint 恢复，是重新启动
      restart()
    } else {
      startFirstTime()
    }
  }
  
  private def restart() {
    // If manual clock is being used for testing, then
    // either set the manual clock to the last checkpointed time,
    // or if the property is defined set it to that time
    if (clock.isInstanceOf[ManualClock]) {
      val lastTime = ssc.initialCheckpoint.checkpointTime.milliseconds
      val jumpTime = ssc.sc.conf.getLong("spark.streaming.manualClock.jump", 0)
      clock.asInstanceOf[ManualClock].setTime(lastTime + jumpTime)
    }

    val batchDuration = ssc.graph.batchDuration

    // Batches when the master was down, that is,
    // between the checkpoint and current restart time
    // 最后一次checkpoint的时间
    val checkpointTime = ssc.initialCheckpoint.checkpointTime
    // 启动后第一个批次的时间
    val restartTime = new Time(timer.getRestartTime(graph.zeroTime.milliseconds))
    // 需要恢复的所有批次时间
    val downTimes = checkpointTime.until(restartTime, batchDuration)
    logInfo("Batches during down time (" + downTimes.size + " batches): "
      + downTimes.mkString(", "))

    // Batches that were unprocessed before failure
    // 上次失败没有处理的批次
    val pendingTimes = ssc.initialCheckpoint.pendingTimes.sorted(Time.ordering)
    logInfo("Batches pending processing (" + pendingTimes.length + " batches): " +
      pendingTimes.mkString(", "))
    // Reschedule jobs for these times
    val timesToReschedule = (pendingTimes ++ downTimes).filter { _ < restartTime }
      .distinct.sorted(Time.ordering)
    logInfo("Batches to reschedule (" + timesToReschedule.length + " batches): " +
      timesToReschedule.mkString(", "))
    timesToReschedule.foreach { time =>
      // Allocate the related blocks when recovering from failure, because some blocks that were
      // added but not allocated, are dangling in the queue after recovering, we have to allocate
      // those blocks to the next batch, which is the batch they were supposed to go.
      jobScheduler.receiverTracker.allocateBlocksToBatch(time) // allocate received blocks to batch
      jobScheduler.submitJobSet(JobSet(time, graph.generateJobs(time)))
    }

    // Restart the timer
    timer.start(restartTime.milliseconds)
    logInfo("Restarted JobGenerator at " + restartTime)
  }
```
##### 恢复StreamingContext 细节

假设开启了并发任务，每5分钟一个批次，第五分钟的batch 执行超时，在第十分钟批次完成后，又过了两分钟，第五分钟的才完成，恢复的时候是怎么恢复的？
* 先从写Checkpoint开始：
    1. 第五分钟开始，触发checkpoint，生成checkpoint目录 `checkpoint-5`，把第五分钟的RDD添加到 `generatedRDDs`
    2. 第十分钟开始，触发checkpoint，生成checkpoint目录 `checkpoint-10`，把第十分钟的RDD添加到 `generatedRDDs`
    3. 第十分钟结束，触发clearMetadata，clearMetadata分为两步，第一步清除Metadata，第二部DoCheckpoint，第一步清除Metadata把第五分钟的RDD从 `generatedRDDs`移除，第二步，做checkpoint，把`checkpoint-10` 改为`checkpoint-10.bk`,从新生成`checkpoint-10`
    4. 第五分钟结束，触发checkpoint，根据最新的Checkpoint时间，发现最新的是 `checkpoint-10`，生成Checkpoint 文件`checkpoint-10`，把以前的`checkpoint-10`改为 `checkpoint-10.bk`，最新的文件`checkpoint-10`的数据从 `generatedRDDs`得到，所以保存的还是第十分钟的data。
    

* 再说恢复：
    1. 根据目录中时间戳倒序排列，从第一个开始恢复，所以，发现最新的是 `checkpoint-10`，从这个Checkpoint恢复。Checkpoint 对象有两个重要构成，分别是时间、data。data就是 `generatedRDDs`，也就是存储的数据，时间是当前批次的时间
    2. 根据写checkpoint最后一步得知，`checkpoint-10` 里边的时间是第五分钟，数据是第十分钟
    3. 所以页面从第五分钟开始分户，但是第五分钟的恢复数据是从第十分钟来的
#### 如何判断一个DStream是否需要Checkpoint
DStream checkpoint存储的数据一般为RDD对象，特殊除外(DirectKafkaInputDStream)。
Checkpoint 里边包含DStreamGraph对象，这个对象包含所有的DStream，恢复会同时全部恢复。不同的DStream对应不同的update()和restore()方法。有些DStream是不需要做Checkpoint的，只针对部分需要做Checkpoint，判断是否这个对象需要Checkpoint的条件在update()方法，不同的DStream可能有自己的update()，比如DirectKafkaInputDStream，但是大部分还是用的DStream的update()方法。

##### 1. 先看DStream自己的update()方法 -- DStream默认使用DStreamCheckpointData，也就是他的update()方法。但是对DirectKafkaInputDStream除外，它重载了update()方法，这里现在只考虑默认的。
``` scala
  def update(time: Time) {

    // Get the checkpointed RDDs from the generated RDDs
    // 首先判断是否定义了checkpointFiles，大部分是没有定义这个的，所以不需要对这个DStream做checkpoint
    val checkpointFiles = dstream.generatedRDDs.filter(_._2.getCheckpointFile.isDefined)
                                       .map(x => (x._1, x._2.getCheckpointFile.get))
    logDebug("Current checkpoint files:\n" + checkpointFiles.toSeq.mkString("\n"))

    // Add the checkpoint files to the data to be serialized
    if (!checkpointFiles.isEmpty) {
      currentCheckpointFiles.clear()
      currentCheckpointFiles ++= checkpointFiles
      // Add the current checkpoint files to the map of all checkpoint files
      // This will be used to delete old checkpoint files
      timeToCheckpointFile ++= currentCheckpointFiles
      // Remember the time of the oldest checkpoint RDD in current state
      timeToOldestCheckpointFileTime(time) = currentCheckpointFiles.keys.min(Time.ordering)
    }
  }
```
##### 2. 上一步骤的 "`_._2.getCheckpointFile.isDefined`" 如何定义
``` scala
  def getCheckpointFile: Option[String] = {
    checkpointData match {
      case Some(reliable: ReliableRDDCheckpointData[T]) => reliable.getCheckpointDir
      case _ => None
    }
  }
```
就是表名，如果这个rdd的checkpointData不为空，就做checkpoint。

##### 3. RDD的checkpointData初始化
默认，RDD的checkpointData初始化为空，只有显式调用RDD#checkpoint()的时候，才会给checkpointData初始化值。
``` scala
  def checkpoint(): Unit = RDDCheckpointData.synchronized {
    // NOTE: we use a global lock here due to complexities downstream with ensuring
    // children RDD partitions point to the correct parent partitions. In the future
    // we should revisit this consideration.
    if (context.checkpointDir.isEmpty) {
      throw new SparkException("Checkpoint directory has not been set in the SparkContext")
    } else if (checkpointData.isEmpty) {
      checkpointData = Some(new ReliableRDDCheckpointData(this))
    }
  }
```
##### 4. 什么时候调用RDD#checkpoint()
DStream 在刚开始生成批次信息的时候逐渐生成，生成的时候会执行RDD#checkpoint()。getOrCompute的调用流程如下：
JobGenerator#generateJobs() -> DStreamGraph#generateJobs() -> 多个outputStream依次执行DStream#generateJob() -> outputStream执行DStream#getOrCompute(time: Time)
代码如下：
``` scala
  private[streaming] final def getOrCompute(time: Time): Option[RDD[T]] = {
    // If RDD was already generated, then retrieve it from HashMap,
    // or else compute the RDD
    generatedRDDs.get(time).orElse {
      // Compute the RDD if time is valid (e.g. correct time in a sliding window)
      // of RDD generation, else generate nothing.
      if (isTimeValid(time)) {

        val rddOption = createRDDWithLocalProperties(time, displayInnerRDDOps = false) {
          // Disable checks for existing output directories in jobs launched by the streaming
          // scheduler, since we may need to write output to an existing directory during checkpoint
          // recovery; see SPARK-4835 for more details. We need to have this call here because
          // compute() might cause Spark jobs to be launched.
          SparkHadoopWriterUtils.disableOutputSpecValidation.withValue(true) {
            // 第一次进来的是output DStream，compute方法会寻找依赖DStream，直到找到最初的Input DStream
            // 也就是说，这个是个递归调用，compute会调用parent 的getOrCompute方法
            compute(time)
          }
        }

        rddOption.foreach { case newRDD =>
          // Register the generated RDD for caching and checkpointing
          if (storageLevel != StorageLevel.NONE) {
            newRDD.persist(storageLevel)
            logDebug(s"Persisting RDD ${newRDD.id} for time $time to $storageLevel")
          }
          if (checkpointDuration != null && (time - zeroTime).isMultipleOf(checkpointDuration)) {
            // 在这个地方调用了RDD#checkpoint()
            newRDD.checkpoint()
            logInfo(s"Marking RDD ${newRDD.id} for time $time for checkpointing")
          }
          generatedRDDs.put(time, newRDD)
        }
        rddOption
      } else {
        None
      }
    }
  }
```
上面代码说明了如何调用RDD#checkpoint()，主要是由checkpointDuration确定。

##### 5. checkpointDuration 如何初始化
    * 手动调用DStream 的checkpoint(interval: Duration)
    * 覆盖DStream的mustCheckpoint属性 `private[streaming] val mustCheckpoint = false` -- ReducedWindowedDStream、StateDStream 采用
    * 直接初始化强制赋值 -- MapWithStateDStream采用



#### 缺点

* 不能修改代码，如果修改代码，需要删除历史的checkpoint路径，否则报错
* checkpoint 写入文件为异步操作，可能会落后batch (在DirectKafkaInputStream 下一般不会发生)
* 并发任务情况下，可能发生时间错乱的问题
    * 假如上一个批次的checkpoint未完成，下一个批次的checkpoint已经完成，恢复会跳过上一个未完成的批次，造成数据丢失
* 如果上一个批次正常结束，重新启动会多算一个批次的数据

    
