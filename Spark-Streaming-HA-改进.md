```
   本文基于Spark 2.2.1 
```
#### HA 策略
Spark Streaming的HA策略分为以下两部分
* Driver 端的HA
* Executor 端的HA

#### Driver HA
1. 从技术角度出发的Checkpoint
2. 针对固定输入源的特殊处理 -- 比如Kafka的direct 模式



