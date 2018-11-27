```
   文章基于Flink 1.6
```
#### 下载源码
``` bash
git clone https://github.com/apache/flink
git checkout release-1.6.0
```

#### 编译
``` shell
mvn clean install -DskipTests -Dfast -Dhadoop.version=2.7.3 -Dscala-2.11
```
参数解释：

-Dfast：和-DskipTests 一起加速编译，跳过测试程序、QA plugins, and JavaDocs。

-Dhadoop.version： 指定基于哪个版本的hadoop，如果是cdh的hadoop，修改为-Pvendor-repos -Dhadoop.version=2.6.1-cdh5.0.0

-Dscala-2.11： 指定scala的编译版本，新版本的flink 已经不支持修改flink的scala 版本了。tools/change-scala-version.sh 已经不存在

#### 编译成功后页面
``` bash
[INFO] force-shading ...................................... SUCCESS [  6.935 s]
[INFO] flink .............................................. SUCCESS [  4.682 s]
[INFO] flink-annotations .................................. SUCCESS [  2.876 s]
[INFO] flink-shaded-hadoop ................................ SUCCESS [  0.204 s]
[INFO] flink-shaded-hadoop2 ............................... SUCCESS [ 24.229 s]
[INFO] flink-shaded-hadoop2-uber .......................... SUCCESS [ 22.001 s]
[INFO] flink-shaded-yarn-tests ............................ SUCCESS [ 18.182 s]
[INFO] flink-shaded-curator ............................... SUCCESS [  1.426 s]
[INFO] flink-test-utils-parent ............................ SUCCESS [  0.249 s]
[INFO] flink-test-utils-junit ............................. SUCCESS [  2.056 s]
[INFO] flink-metrics ...................................... SUCCESS [  0.177 s]
[INFO] flink-metrics-core ................................. SUCCESS [  1.852 s]
[INFO] flink-core ......................................... SUCCESS [ 32.769 s]
[INFO] flink-java ......................................... SUCCESS [  9.762 s]
[INFO] flink-scala ........................................ SUCCESS [01:16 min]
[INFO] flink-filesystems .................................. SUCCESS [  0.113 s]
[INFO] flink-hadoop-fs .................................... SUCCESS [  3.398 s]
[INFO] flink-mapr-fs ...................................... SUCCESS [  2.798 s]
[INFO] flink-s3-fs-hadoop ................................. SUCCESS [ 21.970 s]
[INFO] flink-s3-fs-presto ................................. SUCCESS [ 24.958 s]
[INFO] flink-swift-fs-hadoop .............................. SUCCESS [ 19.349 s]
[INFO] flink-queryable-state .............................. SUCCESS [  0.123 s]
[INFO] flink-queryable-state-client-java .................. SUCCESS [  2.348 s]
[INFO] flink-runtime ...................................... SUCCESS [01:46 min]
[INFO] flink-optimizer .................................... SUCCESS [  5.290 s]
[INFO] flink-clients ...................................... SUCCESS [  4.507 s]
[INFO] flink-streaming-java ............................... SUCCESS [ 17.198 s]
[INFO] flink-test-utils ................................... SUCCESS [  7.198 s]
[INFO] flink-runtime-web .................................. SUCCESS [  4.227 s]
[INFO] flink-examples ..................................... SUCCESS [  0.415 s]
[INFO] flink-examples-batch ............................... SUCCESS [ 24.429 s]
[INFO] flink-connectors ................................... SUCCESS [  0.100 s]
[INFO] flink-hadoop-compatibility ......................... SUCCESS [  9.804 s]
[INFO] flink-state-backends ............................... SUCCESS [  0.146 s]
[INFO] flink-statebackend-rocksdb ......................... SUCCESS [  5.652 s]
[INFO] flink-tests ........................................ SUCCESS [01:20 min]
[INFO] flink-streaming-scala .............................. SUCCESS [01:23 min]
[INFO] flink-libraries .................................... SUCCESS [  0.094 s]
[INFO] flink-table ........................................ SUCCESS [03:28 min]
[INFO] flink-orc .......................................... SUCCESS [  2.379 s]
[INFO] flink-jdbc ......................................... SUCCESS [  1.399 s]
[INFO] flink-hbase ........................................ SUCCESS [  8.282 s]
[INFO] flink-hcatalog ..................................... SUCCESS [  9.282 s]
[INFO] flink-formats ...................................... SUCCESS [  0.102 s]
[INFO] flink-avro ......................................... SUCCESS [  6.752 s]
[INFO] flink-json ......................................... SUCCESS [  1.723 s]
[INFO] flink-metrics-jmx .................................. SUCCESS [  1.794 s]
[INFO] flink-connector-kafka-base ......................... SUCCESS [  7.253 s]
[INFO] flink-connector-kafka-0.8 .......................... SUCCESS [  2.799 s]
[INFO] flink-connector-kafka-0.9 .......................... SUCCESS [  4.144 s]
[INFO] flink-connector-kafka-0.10 ......................... SUCCESS [  3.072 s]
[INFO] flink-connector-kafka-0.11 ......................... SUCCESS [  3.387 s]
[INFO] flink-connector-elasticsearch-base ................. SUCCESS [  3.556 s]
[INFO] flink-connector-elasticsearch ...................... SUCCESS [  9.810 s]
[INFO] flink-connector-elasticsearch2 ..................... SUCCESS [ 14.520 s]
[INFO] flink-connector-elasticsearch5 ..................... SUCCESS [ 15.969 s]
[INFO] flink-connector-elasticsearch6 ..................... SUCCESS [  5.117 s]
[INFO] flink-connector-rabbitmq ........................... SUCCESS [  1.458 s]
[INFO] flink-connector-twitter ............................ SUCCESS [  3.198 s]
[INFO] flink-connector-nifi ............................... SUCCESS [  2.802 s]
[INFO] flink-connector-cassandra .......................... SUCCESS [  6.008 s]
[INFO] flink-connector-filesystem ......................... SUCCESS [  3.071 s]
[INFO] flink-avro-confluent-registry ...................... SUCCESS [  1.468 s]
[INFO] flink-parquet ...................................... SUCCESS [  2.494 s]
[INFO] flink-examples-streaming ........................... SUCCESS [ 29.562 s]
[INFO] flink-examples-table ............................... SUCCESS [ 16.110 s]
[INFO] flink-container .................................... SUCCESS [  1.166 s]
[INFO] flink-queryable-state-runtime ...................... SUCCESS [  2.218 s]
[INFO] flink-end-to-end-tests ............................. SUCCESS [  0.147 s]
[INFO] flink-parent-child-classloading-test ............... SUCCESS [  0.964 s]
[INFO] flink-dataset-allround-test ........................ SUCCESS [  0.867 s]
[INFO] flink-datastream-allround-test ..................... SUCCESS [  1.951 s]
[INFO] flink-stream-sql-test .............................. SUCCESS [  1.008 s]
[INFO] flink-bucketing-sink-test .......................... SUCCESS [  2.233 s]
[INFO] flink-distributed-cache-via-blob ................... SUCCESS [  1.040 s]
[INFO] flink-high-parallelism-iterations-test ............. SUCCESS [  9.827 s]
[INFO] flink-stream-stateful-job-upgrade-test ............. SUCCESS [  1.534 s]
[INFO] flink-queryable-state-test ......................... SUCCESS [  2.553 s]
[INFO] flink-local-recovery-and-allocation-test ........... SUCCESS [  0.844 s]
[INFO] flink-elasticsearch1-test .......................... SUCCESS [  4.149 s]
[INFO] flink-elasticsearch2-test .......................... SUCCESS [  5.478 s]
[INFO] flink-elasticsearch5-test .......................... SUCCESS [  7.262 s]
[INFO] flink-elasticsearch6-test .......................... SUCCESS [  4.549 s]
[INFO] flink-quickstart ................................... SUCCESS [  2.193 s]
[INFO] flink-quickstart-java .............................. SUCCESS [  1.937 s]
[INFO] flink-quickstart-scala ............................. SUCCESS [  0.846 s]
[INFO] flink-quickstart-test .............................. SUCCESS [  1.582 s]
[INFO] flink-confluent-schema-registry .................... SUCCESS [  2.596 s]
[INFO] flink-stream-state-ttl-test ........................ SUCCESS [  1.818 s]
[INFO] flink-sql-client-test .............................. SUCCESS [  1.490 s]
[INFO] flink-streaming-file-sink-test ..................... SUCCESS [  0.832 s]
[INFO] flink-gelly ........................................ SUCCESS [  9.601 s]
[INFO] flink-gelly-scala .................................. SUCCESS [ 40.289 s]
[INFO] flink-gelly-examples ............................... SUCCESS [ 14.824 s]
[INFO] flink-python ....................................... SUCCESS [  1.882 s]
[INFO] flink-sql-client ................................... SUCCESS [  9.130 s]
[INFO] flink-ml ........................................... SUCCESS [01:21 min]
[INFO] flink-cep .......................................... SUCCESS [  8.361 s]
[INFO] flink-cep-scala .................................... SUCCESS [ 21.004 s]
[INFO] flink-streaming-python ............................. SUCCESS [  6.726 s]
[INFO] flink-scala-shell .................................. SUCCESS [ 18.376 s]
[INFO] flink-contrib ...................................... SUCCESS [  0.114 s]
[INFO] flink-storm ........................................ SUCCESS [02:30 min]
[INFO] flink-storm-examples ............................... SUCCESS [43:25 min]
[INFO] flink-connector-wikiedits .......................... SUCCESS [  1.345 s]
[INFO] flink-mesos ........................................ SUCCESS [ 44.781 s]
[INFO] flink-yarn ......................................... SUCCESS [ 22.158 s]
[INFO] flink-metrics-dropwizard ........................... SUCCESS [  1.102 s]
[INFO] flink-metrics-ganglia .............................. SUCCESS [  2.685 s]
[INFO] flink-metrics-graphite ............................. SUCCESS [  0.880 s]
[INFO] flink-metrics-prometheus ........................... SUCCESS [  8.242 s]
[INFO] flink-metrics-statsd ............................... SUCCESS [  0.849 s]
[INFO] flink-metrics-datadog .............................. SUCCESS [  0.755 s]
[INFO] flink-metrics-slf4j ................................ SUCCESS [  0.863 s]
[INFO] flink-dist ......................................... SUCCESS [ 27.017 s]
[INFO] flink-yarn-tests ................................... SUCCESS [ 58.900 s]
[INFO] flink-fs-tests ..................................... SUCCESS [  1.571 s]
[INFO] flink-docs ......................................... SUCCESS [ 14.159 s]
[INFO] ------------------------------------------------------------------------
[INFO] BUILD SUCCESS
[INFO] ------------------------------------------------------------------------
[INFO] Total time: 01:10 h
[INFO] Finished at: 2018-11-27T11:30:25+08:00
[INFO] Final Memory: 309M/1339M
[INFO] ------------------------------------------------------------------------
```
第一次编译需要下载很多依赖，会非常慢。
