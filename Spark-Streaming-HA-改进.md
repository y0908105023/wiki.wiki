```
   本文基于Spark 2.2.1 
```
[TOC]
#### HA 策略
Spark Streaming的HA策略分为以下两部分
* Driver 端的HA
* Executor 端的HA

#### Driver HA
1. 从技术角度出发的Checkpoint
2. 针对固定输入源的特殊处理 -- 比如Kafka的direct 模式保存offset

##### Checkpoint 方式的优缺点
Checkpoint 介绍：[Spark Streaming Checkpoint流程](https://github.com/y0908105023/wiki/wiki/spark-checkpoint-%E8%AF%A6%E8%A7%A3)。此处在大致介绍一下

写流程：
1. 触发Checkpoint 事件
2. 更新DStreamGraph 的所有outputStream。outputStream就是ForeachDStream
3. 更新outputStream 的同时，更新自己依赖的DStream，不同的DStream有不同的更新方法
4. 将Checkpoint 对象异步写入文件
5. 判断是否需要清除历史的CheckpointData

恢复流程：
1. 通过传入的CheckpointDir路径，查出所有的文件
2. 根据文件名上的时间，反序排列生成数组
3. 从数组第一个文件名的文件，恢复成为Checkpoint对象
4. 通过Checkpoint恢复StreamingContext对象
5. 通过Checkpoint恢复JobGenerator，生成丢失的批次

缺点：
* 不能更新代码，更新代码则必须删除历史的checkpoint，否则不能启动成功，或者是启动的是历史
* checkpoint 写入文件为异步操作，可能会落后batch (在DirectKafkaInputStream 下一般不会发生)
* 并发任务情况下，可能发生时间错乱的问题
  假如上一个批次的checkpoint未完成，下一个批次的checkpoint已经完成，恢复会跳过上一个未完成的批次，造成数据丢失
* 如果上一个批次正常结束，重新启动会多算一个批次的数据 – 只针对DirectKafkaInputDStream
* 从Checkpoint恢复的所有批次，ui页面显示records都为0

##### 保存offset方式
保存offset的方法
``` scala
kafkaStream.foreachRDD { (rdd: RDD[ConsumerRecord[String, String]], time: Time) =>
  val offsets = rdd.asInstanceOf[HasOffsetRanges].offsetRanges
  val data = rdd.map(_.value).collect()
  collectedData.addAll(Arrays.asList(data: _*))
  kafkaStream.asInstanceOf[CanCommitOffsets]
    .commitAsync(offsets, new OffsetCommitCallback() {
      def onComplete(m: JMap[TopicPartition, OffsetAndMetadata], e: Exception) {
        if (null != e) {
          logError("commit failed", e)
        }
      }
    })
}
```
缺点：
因为提交offset 是调用的是DirectKafkaInputDStream 的提交方法，但是DirectKafkaInputDStream 并不值得批次何时结束，所以它每次在生成批次的时候，提交上一个批次的offset。

#### Executor HA
