```
Flume 版本基于1.8.0
```

#### Flume SpillableMemory 大致介绍
Event数据存储在内存中和磁盘上，当内存队列满了，会持久化到磁盘文件。这个channel 同时拥有FileChannel 和 MemoryChannel的优点，也同时有他们的缺点。

#### 配置常见误解
* 不支持自动启动，必须加入no-reload-conf false
* 数据是否开始写磁盘是由两个参数决定的
    * memoryCapacity  有配置决定，例子 `agent.channels.channel1.memoryCapacity = 6000000`
    * byteCapacity 有下面公式决定
``` java
private static final Long defaultByteCapacity
    = (long) (Runtime.getRuntime().maxMemory() * .80);

byteCapacity = (int) ((context.getLong(BYTE_CAPACITY, defaultByteCapacity) *
                      (1 - byteCapacityBufferPercentage * .01)) / avgEventSize);
```
