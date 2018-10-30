```
本文基于kafka 0.10.2.1：
```

#### KafkaProducer 例子
``` scala
object MyProducer {

  def main(args: Array[String]): Unit = {

    val props = new HashMap[String, Object]()
    val username = "user"
    val password = "password"
    props.put("bootstrap.servers", "127.0.0.1:9110,127.0.0.2:9110")
    props.put("security.protocol", "SASL_PLAINTEXT")
    props.put("sasl.mechanism", "PLAIN")
    props.put("request.required.acks", "1")

    props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer")
    props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer")
    props.put("sasl.jaas.config", "org.apache.kafka.common.security.plain.PlainLoginModule required username=\""+username+"\" password=\""+password+"\";")
    val topic = "testTopic"

    val procuder = new KafkaProducer[String, String](props)
    (0 to 10).foreach(index => {
      val value = "value_" + index
      println(value)
      val msg = new ProducerRecord[String, String](topic, value)
      procuder.send(msg)
    })

    procuder.flush()
    procuder.close()
  }
}
```
用户在向Kafka 发送数据的时候，只需要两个简单步骤
1. 初始化KafkaProducer 实例
2. 调用 .send() 接口发送数据