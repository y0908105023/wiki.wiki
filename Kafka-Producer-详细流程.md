```
本文基于kafka 0.10.2.1：
```

#### KafkaProducer 例子
``` scala
  object MyProducer {

  def main(args: Array[String]): Unit = {
    val props = new HashMap[String, Object]()
    props.put("bootstrap.servers", "127.0.0.1:9110,127.0.0.2:9110")
    props.put("request.required.acks", "1")
    props.put("timeout.ms", "30000")

    props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer")
    props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer")

    val topic = "testFlink"
    val df = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
    val procuder = new KafkaProducer[String, String](props)
    var index = 1

    val task = new TimerTask() {
      override def run(): Unit = {
        val time = df.format(System.currentTimeMillis())
        val value = "Yang " + index
        val msg = new ProducerRecord[String, String](topic, value)
        procuder.send(msg, new SinkCallback())

        println(time + " :" + value)
        if (index % 5 == 0) {
          procuder.flush()
          try {
            future.get()
            index = 1
          } catch {
            case e: Exception => {
              val myex = e
              println("Get Error: " + e.getMessage)
            }
          }
          procuder.flush()
        } else {
          index += 1
        }
      }
    }

    val timer = new Timer()
    timer.scheduleAtFixedRate(task, 0, 1000)
  }
  class SinkCallback extends Callback {
    override def onCompletion(metadata: RecordMetadata, exception: Exception): Unit = {
      if (exception !=null)
        println("exception = " + exception)
    }
  }
 }

```
用户在向Kafka 发送数据的时候，只需要两个简单步骤
1. 初始化KafkaProducer 实例
2. 调用 .send() 接口发送数据