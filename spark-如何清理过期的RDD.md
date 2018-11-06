```
      本文基于Spark 2.2.1，基于Spark Streaming做讲解
```
#### 清除数据策略
* 1、ContextCleaner 定时清理
* 2、每次执行完之后清理

#### ContextCleaner 
###### ContextCleaner 初始化
下面这段源码是SparkContext在初始化的时候执行的，也就是说，ContextCleaner 也是跟SparkContext 一起初始化的。
``` scala
  _cleaner =
  if (_conf.getBoolean("spark.cleaner.referenceTracking", true)) {
    Some(new ContextCleaner(this))
  } else {
    None
  }
  _cleaner.foreach(_.start())
```
上面源码调用start() 方法后，如下面源码：
``` scala
  private val cleaningThread = new Thread() { override def run() { keepCleaning() }}
  private val periodicGCInterval =
    sc.conf.getTimeAsSeconds("spark.cleaner.periodicGC.interval", "30min")
  def start(): Unit = {
    cleaningThread.setDaemon(true)
    cleaningThread.setName("Spark Context Cleaner")
    cleaningThread.start()
    periodicGCService.scheduleAtFixedRate(new Runnable {
      override def run(): Unit = System.gc()
    }, periodicGCInterval, periodicGCInterval, TimeUnit.SECONDS)
  }
```
上面这段代码做了两件事：
* 1、启动cleaningThread 线程，调用keepCleaning() 
* 2、定时调用System.gc()，默认30min一次

下面看看keepCleaning() 做了什么：
``` scala
  private def keepCleaning(): Unit = Utils.tryOrStopSparkContext(sc) {
    while (!stopped) {
      try {
        val reference = Option(referenceQueue.remove(ContextCleaner.REF_QUEUE_POLL_TIMEOUT))
          .map(_.asInstanceOf[CleanupTaskWeakReference])
        // Synchronize here to avoid being interrupted on stop()
        synchronized {
          reference.foreach { ref =>
            logDebug("Got cleaning task " + ref.task)
            referenceBuffer.remove(ref)
            ref.task match {
              case CleanRDD(rddId) =>
                doCleanupRDD(rddId, blocking = blockOnCleanupTasks)
              case CleanShuffle(shuffleId) =>
                doCleanupShuffle(shuffleId, blocking = blockOnShuffleCleanupTasks)
              case CleanBroadcast(broadcastId) =>
                doCleanupBroadcast(broadcastId, blocking = blockOnCleanupTasks)
              case CleanAccum(accId) =>
                doCleanupAccum(accId, blocking = blockOnCleanupTasks)
              case CleanCheckpoint(rddId) =>
                doCleanCheckpoint(rddId)
            }
          }
        }
      } catch {
        case ie: InterruptedException if stopped => // ignore
        case e: Exception => logError("Error in cleaning thread", e)
      }
    }
  }
```
keepCleaning 中，一直找referenceQueue 中是否有超时的对象，这里边超时就是认为可以被清理掉了，这些被清理的类型包括
* RDD 
* Shuffle 文件
* Broadcast 对象
* 计数器
* Checkpoint 对象
