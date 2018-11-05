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
|OFF_HEAP |RDD的数据序例化之后存储至Tachyon。相比于MEMORY_ONLY_SER，OFF_HEAP能够减少垃圾回收开销、使得Spark Executor更“小”更“轻”的同时可以共享内存；而且数据存储于Tachyon中，Spark集群节点故障并不会造成数据丢失，因此这种方式在“大”内存或多并发应用的场景下是很有吸引力的 |


#### cache 使用场景
对于重复使用的RDD/DStream ，我们可以把它缓存到内存或者其他地方，再次使用的时候，不会根据依赖重新去计算数据。

#### 取消持久化
RDD.unpersist()

#### 持久化源码调用过程
* 1、首先由程序显式调用cache||persist，调用后给RDD设置level
* 2、由于RDD 是懒加载，只有真正需要RDD的时候才会被生成，所以在生成RDD的时候，会根据level做判断，源码如下：
``` scala
  final def iterator(split: Partition, context: TaskContext): Iterator[T] = {
    if (storageLevel != StorageLevel.NONE) {
      getOrCompute(split, context)
    } else {
      computeOrReadCheckpoint(split, context)
    }
  }
```
* 3、getOrCompute 就是根据RDD的RDDBlockId作为BlockManager 的key，判断是否缓存过这个RDD，如果没有，通过依赖计算生成，然后放入到BlockManager 中。如果已经存在，则直接从BlockManager 获取
