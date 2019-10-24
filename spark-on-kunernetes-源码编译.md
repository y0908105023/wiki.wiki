```
本文基于spark 2.4.0
```

#### 环境准备
1. scala version >= 2.11.*
2. java version >= 1.8.*
3. maven version >= 3.5.4

#### 编译命令
``` bash
mvn -Pkubernetes clean install -Dmaven.test.skip=true
```

#### 编译结果
``` bash
[INFO] ------------------------------------------------------------------------
[INFO] Reactor Summary:
[INFO]
[INFO] Spark Project Parent POM 2.4.0 ..................... SUCCESS [  4.356 s]
[INFO] Spark Project Tags ................................. SUCCESS [  4.768 s]
[INFO] Spark Project Sketch ............................... SUCCESS [  2.039 s]
[INFO] Spark Project Local DB ............................. SUCCESS [  2.504 s]
[INFO] Spark Project Networking ........................... SUCCESS [  4.969 s]
[INFO] Spark Project Shuffle Streaming Service ............ SUCCESS [  2.610 s]
[INFO] Spark Project Unsafe ............................... SUCCESS [  2.461 s]
[INFO] Spark Project Launcher ............................. SUCCESS [  4.180 s]
[INFO] Spark Project Core ................................. SUCCESS [01:14 min]
[INFO] Spark Project ML Local Library ..................... SUCCESS [  9.132 s]
[INFO] Spark Project GraphX ............................... SUCCESS [ 16.385 s]
[INFO] Spark Project Streaming ............................ SUCCESS [ 26.963 s]
[INFO] Spark Project Catalyst ............................. SUCCESS [01:14 min]
[INFO] Spark Project SQL .................................. SUCCESS [01:14 min]
[INFO] Spark Project ML Library ........................... SUCCESS [01:26 min]
[INFO] Spark Project Tools ................................ SUCCESS [  5.591 s]
[INFO] Spark Project Hive ................................. SUCCESS [ 30.665 s]
[INFO] Spark Project REPL ................................. SUCCESS [ 11.038 s]
[INFO] Spark Project Kubernetes ........................... SUCCESS [ 30.923 s]
[INFO] Spark Project Assembly ............................. SUCCESS [  3.102 s]
[INFO] Spark Integration for Kafka 0.10 ................... SUCCESS [ 13.409 s]
[INFO] Kafka 0.10+ Source for Structured Streaming ........ SUCCESS [ 19.858 s]
[INFO] Spark Project Examples ............................. SUCCESS [ 36.707 s]
[INFO] Spark Integration for Kafka 0.10 Assembly .......... SUCCESS [  4.070 s]
[INFO] Spark Avro 2.4.0 ................................... SUCCESS [ 11.782 s]
[INFO] ------------------------------------------------------------------------
[INFO] BUILD SUCCESS
[INFO] ------------------------------------------------------------------------
[INFO] Total time: 09:18 min
[INFO] Finished at: 2019-10-24T19:30:15+08:00
[INFO] ------------------------------------------------------------------------
```