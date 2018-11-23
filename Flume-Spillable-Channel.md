```
     本文基于Flume 1.8.0
```
#### Spillable Channel简介
Spillable 把Event数据存储在内存中和磁盘上，当内存队列满了，会持久化到磁盘文件。这个channel 同时拥有FileChannel 和 MemoryChannel的优点，也同时有他们的缺点。

#### SpillableMemoryChannel 类图
![](https://github.com/y0908105023/wiki/blob/master/jpg/SpillableMemoryChannel_pic.png)

#### 配置例子
```
openapi.sources = openapi_s1
openapi.channels = openapi_c1
openapi.sinks = openapi_k1
## 数据源
openapi.sources.openapi_s1.type = org.apache.flume.source.scribe.ScribeSource
openapi.sources.openapi_s1.host=0.0.0.0
openapi.sources.openapi_s1.port = 1463
openapi.sources.openapi_s1.maxReadBufferBytes = 663840000
openapi.sources.openapi_s1.workerThreads = 2
## source bind channel
openapi.sources.openapi_s1.channels = openapi_c1
## interceptor
openapi.sources.openapi_s1.interceptors=i1
openapi.sources.openapi_s1.interceptors.i1.type = org.apahce.flume.sina.CategoryInteceptor$Builder
openapi.sources.openapi_s1.interceptors.i1.topics = testFlink,yangshuotesttopic
## channel 配置
openapi.channels.openapi_c1.type = SPILLABLEMEMORY
## 内存配置
openapi.channels.openapi_c1.memoryCapacity = 1000
openapi.channels.openapi_c1.overflowCapacity = 1000000
openapi.channels.openapi_c1.byteCapacity = 800000
## 文件channel配置
#存放检查点目录
openapi.channels.openapi_c1.checkpointDir = /data0/yangshuo7/flume/checkpoint8
#数据存放目录
openapi.channels.openapi_c1.dataDirs = /data0/yangshuo7/flume/openapi8
## 单个日志记录文件最大限制
openapi.channels.openapi_c1.maxFileSize = 400000000
## checkpoint 时间间隔
openapi.channels.openapi_c1.checkpointInterval = 1000000
openapi.channels.openapi_c1.checkpointOnClose = true
## 内存、文件通用配置
## channel优化配置
openapi.channels.openapi_c1.transactionCapacity = 5000
 
openapi.sinks.openapi_k1.channel = openapi_c1
openapi.sinks.openapi_k1.type = org.apache.flume.sink.kafka.KafkaSink
openapi.sinks.openapi_k1.kafka.topic = %{category}
openapi.sinks.openapi_k1.kafka.bootstrap.servers = 192.168.0.1:9110,192.168.0.2:9110
openapi.sinks.openapi_k1.kafka.serializer.appendNewline=false
openapi.sinks.openapi_k1.flumeBatchSize = 500
openapi.sinks.openapi_k1.kafka.producer.acks = 1
openapi.sinks.openapi_k1.kafka.producer.linger.ms = 300
openapi.sinks.openapi_k1.kafka.producer.compression.type = snappy
```
#### 注意事项
* 除了 keep-alive 和 capacity，file channel的所有配置参数都支持
* 该通道对于在正常操作过程中需要高吞吐量的内存通道来说是理想的，但同时也需要更大的文件通道容量，以便更好地容忍间歇性的下沉端中断或降低排放率。在这种异常情况下，吞吐量将减少到文件通道速度
* flume 重新启动，在内存中的数据会丢失

