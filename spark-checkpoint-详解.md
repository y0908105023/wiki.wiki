```
本文基于spark 2.2.1：

  集群管理是yarn，启动模式为yarn cluster。主要介绍Streaming 方式的checkpoint
```
#### 触发条件
* 1：一个batch完成之后
* 2：一个Job（action）完成之后

#### 源码调用流程