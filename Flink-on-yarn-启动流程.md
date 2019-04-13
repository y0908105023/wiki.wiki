```
Flink on yarn 1.6.0，detached mode
```
#### 启动脚本开始
```bash
exec $JAVA_RUN $JVM_ARGS "${log_setting[@]}" -classpath "`manglePathList "$CC_CLASSPATH:$INTERNAL_HADOOP_CLASSPATHS"`" org.apache.flink.client.cli.CliFrontend "$@"
```
启动是从CliFrontend.java#main() 开始，首先调用用户代码，生成JobGraph,判断启动模式，如果是detached，开始启动ApplicationMaster，启动完ApplicationMaster，然后在启动TaskExecutor。

[对应的visio图](https://github.com/y0908105023/wiki/blob/master/visio/flink_start.vsdx)
