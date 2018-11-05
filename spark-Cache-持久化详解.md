#### 持久化方法
RDD.cache()
RDD.persist(StorageLevel)

#### cache vs persist
``` scala
  def cache(): this.type = persist()
  def persist(): this.type = persist(StorageLevel.MEMORY_ONLY)
```
可以看出cache 是persist的一种特殊形式

#### 常用的持久化级别
| level| Meaning |
|-|-|
|MEMORY_ONLY |内存中，默认策略， 如果内存不够， 则数据就不会进行持久化|
|MEMORY_AND_DISK  |先放内存， 如果内存不够， spill 到磁盘 |
|MEMORY_ONLY_SER  |同 MEMORY_ONLY， 只不过会对数据进行序列化，序列化为字节数组 |
|MEMORY_AND_DISK_SER  |同 MEMORY_AND_DISK ， 只不过会对数据进行序列化，序列化为字节数组 |
|DISK_ONLY  |只写磁盘 |
|MEMORY_ONLY_2  |只写磁盘， 复制因子为 2， 会复制1个副本到其他节点 |


#### cache 使用场景
对于重复使用的RDD/DStream ，我们可以把它缓存到内存或者其他地方，再次使用的时候，不会根据依赖重新去计算数据。

#### cache 使用场景