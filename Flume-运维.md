```
本文基于flume 1.8.0
```
#### Flume优化配置
* 合理设置批次大小，做到 batchSize <= transactionCapacity < capacity
* 做好内存预先分配，防止full gc。
```
1、假如目前是memory channel,分配capacity为100w，一条记录500B，那么需要内存为 500*100W/1024 = 500M,因为默认byteCapacityBufferPercentage(Event中header占内存的比例)为20%，那么body为80%，则总内存为500M/0.8 = 625M,加上Flume本身运行需要的内存，则最低需要700M
2、假如目前是file channel，分配草capacity是1000w，在flume中，针对每条消息是固定长度的hashmap，如果出现堆积，总共1000w条数据，也就是1000W长度的hashmap，需要内存为1g，再加上其他的内存使用，最低需要1.1G
3、假如目前是memory channel,并且同时存在两个channel，每个channel需要的内存公式为：byteCapacity * (1 – byteCapacityBufferPercentage *0.01 )，其中byteCapacity 是总内存大小，那么两个就是1*0.8+1*0.8=1.6>1,如果出现堆积，就肯定会出现full gc
```
* 增加监控
flume自带的有jmx、ganglia、http监控，可以通过监控程序，获取flume运行状态
        
#### 三个size之间的关系
* pacity 一般需要调大，这样就能容纳足够多发送过来的event，并且设置sink消费的速度，要大于生产的速度
* batchSize <= transactionCapacity < capacity. 一般情况下，transactionCapacity=n * sink batchSize
* transactionCapacity  一般情况下要等于客户端设置的batchSize 大小
* 一个source 可以指定多个channel，一个channel可以指定多个sink（这个功能在flume 1.3.0 之后才支持 https://issues.apache.org/jira/browse/FLUME-1479）但是一个sink只能指定一个channel

* 