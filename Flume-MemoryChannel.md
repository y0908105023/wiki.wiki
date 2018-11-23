``` 
  文章基于Flume 1.8.0
```
#### 内存Channel 简介
Event 存储在内存队列中，队列大小可以配置，对于需要更高吞吐量并准备在Agent 失败的情况下丢失数据的流来说，他是非常理想的。

#### 性能测试(数据来源网络)
###### Hdfs sink
Memory Channel
Event Size：500Bytes
Sink： Hdfs

| SInks Num|Batch Size:1200000 with Snappy| Batch Size:1400000 with Snappy| Batch Size: 1200000 with Sequence File|
|-|-|-|-|
|1 |34.3 k (17 MB/s) |33 k |33 k |
|2 |71 k (17 MB/s) |75 k |69 k |
|4 |141 k (17 MB/s) |145 k |141 k |
|8 |271 k (17 MB/s) |273 k |251 k |
|12 |382 k (17 MB/s) |380 k |370 k |
|16 |478 k (17 MB/s) |538 k |486 k |

###### Hbase sink
Memory Channel
Sink： Hbase
Sink num： 1

|Event Size|Batch Size：1|Batch Size：100|Batch Size：1000|Batch Size：10000|
|-|-|-|-|-|
|500| |11MB/S| |11MB/S|
|1000|0.5MB/S|14MB/S|22MB/S|27MB/S|

###### ASync Hbase sink
Memory Channel
Serializer: SimpleAsyncHbaseEventSerializer
Total Sinks: 1

|Event Size| Batch Size: 1| Batch Size: 100| Batch Size: 1000|
|-|-|-|-|
|500||0.4M/S|0.5M/S|
|1000|0.8M/S|0.8M/S|0.9M/S|
