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
* 3、Client#main 初始化Client 对象，并调用run()方法，run方法内部调用submitApplication，初始化yarnClient 对象，用来获取container资源。调用createContainerLaunchContext，启动ContainerLaunchContext，用来启动ApplicationMaster。此过程类似于hadoop 提交application过程。
``` scala
  def main(argStrings: Array[String]) {
    // 忽略代码
    val args = new ClientArguments(argStrings)
    new Client(args, sparkConf).run()
  }
  def run(): Unit = {
    this.appId = submitApplication()
    // 忽略代码
  }
  def submitApplication(): ApplicationId = {
    var appId: ApplicationId = null
    try {
      launcherBackend.connect()
      // Setup the credentials before doing anything else,
      // so we have don't have issues at any point.
      setupCredentials()
      yarnClient.init(yarnConf)
      yarnClient.start()

      logInfo("Requesting a new application from cluster with %d NodeManagers"
        .format(yarnClient.getYarnClusterMetrics.getNumNodeManagers))

      // Get a new application from our RM
      val newApp = yarnClient.createApplication()
      val newAppResponse = newApp.getNewApplicationResponse()
      appId = newAppResponse.getApplicationId()

      new CallerContext("CLIENT", sparkConf.get(APP_CALLER_CONTEXT),
        Option(appId.toString)).setCurrentContext()

      // Verify whether the cluster has enough resources for our AM
      verifyClusterResources(newAppResponse)

      // Set up the appropriate contexts to launch our AM
      val containerContext = createContainerLaunchContext(newAppResponse)
      val appContext = createApplicationSubmissionContext(newApp, containerContext)

      // Finally, submit and monitor the application
      logInfo(s"Submitting application $appId to ResourceManager")
      yarnClient.submitApplication(appContext)
      launcherBackend.setAppId(appId.toString)
      reportLauncherState(SparkAppHandle.State.SUBMITTED)

      appId
    } catch {
      // 忽略代码
  }
```
* 4、启动ApplicationMaster，然后注册driver，并启动指定数量的container作为executor，并启动所有的container。
``` scala
  // YarnAllocator#runAllocatedContainers
  private def runAllocatedContainers(containersToUse: ArrayBuffer[Container]): Unit = {
    for (container <- containersToUse) {

      if (numExecutorsRunning.get < targetNumExecutors) {
        numExecutorsStarting.incrementAndGet()
        if (launchContainers) {
          launcherPool.execute(new Runnable {
            override def run(): Unit = {
              try {
                new ExecutorRunnable(
                  Some(container),
                  conf,
                  sparkConf,
                  driverUrl,
                  executorId,
                  executorHostname,
                  executorMemory,
                  executorCores,
                  appAttemptId.getApplicationId.toString,
                  securityMgr,
                  localResources
                ).run()
                updateInternalState()
              } catch {
               
              }
            }
          })
        } else {
          // For test only
          updateInternalState()
        }
      } else {
        logInfo(("Skip launching executorRunnable as runnning Excecutors count: %d " +
          "reached target Executors count: %d.").format(
          numExecutorsRunning.get, targetNumExecutors))
      }
    }
  }

  //ExecutorRunnable#run
  def run(): Unit = {
    logDebug("Starting Executor Container")
    nmClient = NMClient.createNMClient()
    nmClient.init(conf)
    nmClient.start()
    startContainer()
  }
```



#### 启动流程图
![启动流程图](https://github.com/y0908105023/wiki/blob/master/jpg/executor_start.png)
