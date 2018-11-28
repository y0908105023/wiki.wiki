```
   Flink 版本 1.6.2
   操作系统： win 10
```
#### 下载安装
下载地址：https://flink.apache.org/downloads.html

#### 解压安装
```
tar -zxvf flink-1.6.2-bin-hadoop27-scala_2.11.tgz
cd flink-1.6.2
```
#### 启动standalon cluster
```
./bin/start-cluster.bat
```
启动成功后可以在http://localhost:8081/#/overview 看到如下页面:

![](https://github.com/y0908105023/wiki/blob/master/jpg/flink-cluster.png)

#### wordcount 例子
``` scala
package org.apache.flink.sina

import org.apache.flink.streaming.api.scala.StreamExecutionEnvironment
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.api.scala._


/**
  * Description: 
  * Created by y0908105023 on 2018/11/28.
  */
object NetwordCount {

  case class WordWithCount(word: String, count: Long)

  def main(args: Array[String]): Unit = {
    // the port to connect to
    val port = 9999

    // get the execution environment
    val env: StreamExecutionEnvironment = StreamExecutionEnvironment.getExecutionEnvironment

    // get input data by connecting to the socket
    val text = env.socketTextStream("localhost", port, '\n')

    // parse the data, group it, window it, and aggregate the counts
    val windowCounts = text.map(_.split("\\s"))
      .flatMap(x => x)
      .map { w => WordWithCount(w, 1) }
      .keyBy("word")
      .timeWindow(Time.seconds(5), Time.seconds(1))
      .sum("count")

    // print the results with a single thread, rather than in parallel
    windowCounts.print().setParallelism(1)

    env.execute("Socket Window WordCount")
  }
}

```