```
Flume 版本基于1.8.0
```

#### Flume SpillableMemory 大致介绍
Event数据存储在内存中和磁盘上，当内存队列满了，会持久化到磁盘文件。这个channel 同时拥有FileChannel 和 MemoryChannel的优点，也同时有他们的缺点。

#### 配置常见误解
* 不支持自动启动，必须加入no-reload-conf false
* 数据是否开始写磁盘是由两个参数决定的,一定要考虑到byteCapacity
    * memoryCapacity  有配置决定，例子 `agent.channels.channel1.memoryCapacity = 6000000`
    * byteCapacity 由下面公式决定 (最大内存*0.8) * (1 - header内存占比) / 平均每条消息大小
``` java
// 运行最大内存的80%
private static final Long defaultByteCapacity
    = (long) (Runtime.getRuntime().maxMemory() * .80);

// （最大内存*0.8） * （1 - header内存占比）/ 平均每条消息大小
byteCapacity = (int) ((context.getLong(BYTE_CAPACITY, defaultByteCapacity) *
                      (1 - byteCapacityBufferPercentage * .01)) / avgEventSize);
```