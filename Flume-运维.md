```
本文基于flume 1.8.0
```
## Flume优化配置
* 合理设置批次大小，做到 batchSize <= transactionCapacity < capacity
* 做好内存预先分配，防止full gc
