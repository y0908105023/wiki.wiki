#### Flume Channel类别
Flume 支持多种类型的channel，包括 memory channel、JDBC channel、File channel、Kafka channel、Spillable channel、Custom channel，这些channel各自有自己的特点。根据需要可以选择不同的类型。

#### Channel之间对比

* Memory Channel	The events are stored in an in-memory queue with configurable max size. It’s ideal for flows that need higher throughput and are prepared to lose the staged data in the event of a agent failures
* JDBC Channel	The events are stored in a persistent storage that’s backed by a database. The JDBC channel currently supports embedded Derby. This is a durable channel that’s ideal for flows where recoverability is important.
* Kafka channel	处在File Channel 和 Memory Channel之间，比File Channel 更高的吞吐，比Memory Channel更高的可靠性
* File Channel	可靠性较高，但是吞吐比较慢
* Spillable Memory Channel	把Event保存到内存队列和本地文件中，数据优先存储在内存队列中，当内存队列满了以后会保存到文件中。Spillable Memory Channel在保持较高性能的同时，又能兼顾可靠性

#### File Channel 配置完整例子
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

#### 提高File Channel 的吞吐量
从参数入手(以下参数只针对FileChannel，在其他channel中会有不同含义)

* dataDirs	Comma separated list of directories for storing log files. Using multiple directories on separate disks can improve file channel peformance 
* transactionCapacity	The maximum size of transaction supported by the channel 。 File channel take 或者 put 每个提交事物的最大event size
* capacity	Maximum capacity of the channel。 File channel队列可存放最大的event size
* batchSize	How many messages to process in one batch. 分为两部分source batchSize 和 channel batSize
     * batchSize 详细解释

When configured by client code using the flume-core-sdk , to send events to flume avro source.
The flume client sdk has an appendBatch method. This will take a list of events and send them to the source as a batch. This is the size of the number of events to be passed to the source at one time.
 
When set as a parameter on HDFS sink (or other sinks which support BatchSize parameter)
This is the number of events written to file before it is flushed to HDFS

#### 参数配置注意事项
* capacity 一般需要调大，这样就能容纳足够多发送过来的event，并且设置sink消费的速度，要大于生产的速度
* batchSize <= transactionCapacity < capacity.
* transactionCapacity  一般情况下要等于客户端设置的batchSize 大小
一个source 可以指定多个channel，一个channel可以指定多个sink（这个功能在flume 1.3.0 之后才支持 https://issues.apache.org/jira/browse/FLUME-1479）但是一个sink只能指定一个channel
File channel 调优后压力测试

#### 下面是官方给的压测数据：
Flume version: 1.4 

Source: 4 x Exec Source, 100k batchSize

HDFS Sink Batch size: 500,000

Event Size: 500 byte events.

Channel: File

flume 官方测试

![flume](https://github.com/y0908105023/wiki/blob/master/jpg/flume-offical-pressure.png)

下面是个人的测试数据：

Flume version: 1.8

Source: 1 x Exec Source, 500 batchSize

Sink：kafka sink

Event Size: 500 byte events.

自己测试结果：
![my](https://github.com/y0908105023/wiki/blob/master/jpg/flume-my-presure.png)

#### channel selector
在多channel的情况下，source发送给channel的方式根据配置channel的 selector.type 来进行分发的。

* selector.type 有三种类型

     * Replicating Channel Selector (default)
               默认值，把source 复制分发到所有的channel

     * Multiplexing Channel Selector
               根据selector.mapping.* 自动选择发送到哪个channel，下面是multipleing channel的例子
```
a1.sources = r1
a1.channels = c1 c2 c3 c4
a1.sources.r1.selector.type = multiplexing
a1.sources.r1.selector.header = state
a1.sources.r1.selector.mapping.CZ = c1
a1.sources.r1.selector.mapping.US = c2 c3
a1.sources.r1.selector.default = c4
```
     * 自定义selector – 轮询selector
优点：可以保证channel之间的数据是非常均衡的，提供并行和吞吐能力，下面是自定义的selector 使用配置例子
```
openapi.sources = openapi_s1
openapi.channels = openapi_c1 openapi_c2
openapi.sinks = openapi_k1

openapi.sources.openapi_s1.type = org.apache.flume.source.scribe.ScribeSource
openapi.sources.openapi_s1.host=0.0.0.0
openapi.sources.openapi_s1.port = 1463
openapi.sources.openapi_s1.maxReadBufferBytes = 663840000
openapi.sources.openapi_s1.workerThreads = 2

### 轮询 selector 配置
openapi.sources.openapi_s1.selector.type = org.apache.flume.channel.RoundRobinChannelSelector
openapi.sources.openapi_s1.channels = openapi_c1 openapi_c2
```

#### 各种配置例子
多dataDirs 例子
agent.channels = fc
agent.sources = sq

agent.channels.fc.type = file
agent.channels.fc.capacity = 1000000
agent.channels.fc.transactionCapacity = 10000
agent.channels.fc.checkpointDir = /data1/fc/checkpoint
agent.channels.fc.dataDirs = /data1/fc/data,/data2/fc/data,/data3/fc/data
agent.channels.fc.useDualCheckpoints = true
agent.channels.fc.backupCheckpointDir = /data4/fc/backup
agent.channels.fc.maxFileSize = 900000000
单source 多channel
openapi.sources = openapi_s1
openapi.channels = openapi_c1 openapi_c2

openapi.sources.openapi_s1.type = org.apache.flume.source.scribe.ScribeSource
openapi.sources.openapi_s1.host=0.0.0.0
openapi.sources.openapi_s1.port = 1463
openapi.sources.openapi_s1.maxReadBufferBytes = 663840000
openapi.sources.openapi_s1.workerThreads = 2
### 轮询 selector 配置
openapi.sources.openapi_s1.selector.type = org.apache.flume.channel.RoundRobinChannelSelector
openapi.sources.openapi_s1.channels = openapi_c1 openapi_c2
单channel 多sinks (主要用来load_balance 或者 failover)
## 此方式虽然是多sink，但是是单线程，效率基本没有提高，主要是为了load_balance（比如：放到不同的hdfs路径） 或者 failover
## 比较常用的是failover，用来防止flume出现问题
openapi.sinkgroups = g1
openapi.sinkgroups.g1.sinks = openapi_k1 openapi_k1 
openapi.sinkgroups.g1.processor.type = load_balance
openapi.channels = openapi_c1
 
openapi.sinks.openapi_k1.channel = openapi_c1
openapi.sinks.openapi_k2.channel = openapi_c1