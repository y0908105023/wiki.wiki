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
* 1、启动cleaningThread 线程
* 2、定时调用System.gc()，默认30min一次
