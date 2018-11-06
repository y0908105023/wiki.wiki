```
本文基于spark 2.2.1：

  集群管理是yarn，启动模式为yarn cluster。主要介绍Streaming 方式的checkpoint
```
#### 触发条件
* 1：一个batch完成之后
* 2：一个Job（action）完成之后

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
#### 源码流程
