```
   本文基于Flume 1.8.0
```
#### FileChannel 简介
可靠性较高，但是吞吐比较慢，保证数据At Least Once

#### 例子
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
## 绑定channel到source
openapi.sources.openapi_s1.channels = openapi_c1
 
## channel 配置
openapi.channels.openapi_c1.type = file
## 存放检查点目录
openapi.channels.openapi_c1.checkpointDir = /data0/yangshuo7/flume/checkpoint
## 数据存放目录
openapi.channels.openapi_c1.dataDirs = /data0/yangshuo7/flume/openapi
#channel的最大容量
openapi.channels.openapi_c1.capacity = 1000000
## checkpoint 时间间隔
openapi.channels.openapi_c1.checkpointInterval = 1000000
openapi.channels.openapi_c1.keep-alive = 3
## channel优化配置
openapi.channels.openapi_c1.transactionCapacity = 5000
openapi.channels.openapi_c1.maxFileSize = 400000000
openapi.channels.openapi_c1.checkpointOnClose = true
 
## sink配置
openapi.sinks.openapi_k1.channel = openapi_c1
openapi.sinks.openapi_k1.type = org.apache.flume.sink.kafka.KafkaSink
openapi.sinks.openapi_k1.kafka.topic = testFlink
openapi.sinks.openapi_k1.kafka.bootstrap.servers = 10.39.40.98:9110,10.39.40.99:9110
openapi.sinks.openapi_k1.kafka.serializer.appendNewline=false
openapi.sinks.openapi_k1.flumeBatchSize = 5000
openapi.sinks.openapi_k1.kafka.producer.acks = 1
openapi.sinks.openapi_k1.kafka.producer.linger.ms = 300
openapi.sinks.openapi_k1.kafka.producer.compression.type = snappy
```
#### 如何提高FileChannel 的吞吐
* 1、配置不同目录(磁盘分区不同)的dataDirs
* 2、增加transactionCapacity
* 3、设置合理的capacity
* 4、sink 增加batchSize
###### batchSize
* 如果是配置在source 端，代表一次发送给channel 的数据量大小
* 如果是配置在sink 端，以hdfs sink为例，代表调用hdfs的flush前，发送给hdfs的event条数

###### capacity vs batchSize vs transactionCapacity 
* capacity 一般需要调大，这样就能容纳足够多发送过来的event
* 正确的设置 batchSize <= transactionCapacity < capacity.
* transactionCapacity  一般情况下要等于客户端设置的batchSize 大小

#### FileChannel 压力测试(数据来源网络)
![压力测试](https://github.com/y0908105023/wiki/blob/master/jpg/flume_batch.png)

自测结果：

![](https://github.com/y0908105023/wiki/blob/master/jpg/flume_pic.png)
