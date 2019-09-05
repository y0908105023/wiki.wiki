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
2. 针对固定输入源的特殊处理 -- 比如Kafka的direct 模式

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


优点：
* 
