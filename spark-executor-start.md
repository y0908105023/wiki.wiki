```
本文基于spark 2.2.1：

  集群管理是yarn，启动模式为yarn cluster
```

* 1、通过脚本SPARK_HOME/bin/spark-submit 调用，提交spark 任务
* 2、执行SparkSubmit#main 方法，检验提交参数是否正确，如果isYarnCluster 是true，提交Client为org.apache.spark.deploy.yarn.Client，如下源码，然后调用Client#main：
``` scala
if (isYarnCluster) {
      childMainClass = "org.apache.spark.deploy.yarn.Client"
      if (args.isPython) {
        childArgs += ("--primary-py-file", args.primaryResource)
        childArgs += ("--class", "org.apache.spark.deploy.PythonRunner")
      } else if (args.isR) {
        val mainFile = new Path(args.primaryResource).getName
        childArgs += ("--primary-r-file", mainFile)
        childArgs += ("--class", "org.apache.spark.deploy.RRunner")
      } else {
        if (args.primaryResource != SparkLauncher.NO_RESOURCE) {
          childArgs += ("--jar", args.primaryResource)
        }
        childArgs += ("--class", args.mainClass)
      }
      if (args.childArgs != null) {
        args.childArgs.foreach { arg => childArgs += ("--arg", arg) }
      }
    }
```
* 3、Client#main 初始化Client 对象，并调用run()方法，方法内部submitApplication，





![启动流程图](https://github.com/y0908105023/wiki/blob/master/jpg/executor_start.png)
