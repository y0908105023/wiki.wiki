```
本文基于kafka 0.10.2.1：
```

#### KafkaProducer 例子
``` java
  public class ProducerTest {
    private static String topicName;
    private static int msgNum;
    private static int key;
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put("bootstrap.servers", "127.0.0.1:9092,127.0.0.2:9092");
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        topicName = "test";
        msgNum = 10; // 发送的消息数
        Producer<String, String> producer = new KafkaProducer<>(props);
        for (int i = 0; i < msgNum; i++) {
            String msg = i + " This is matt's blog.";
            producer.send(new ProducerRecord<String, String>(topicName, msg));
        }
        producer.close();
    }
  }
```
用户在向Kafka 发送数据的时候，只需要两个简单步骤
1. 初始化KafkaProducer 实例
2. 调用 .send() 接口发送数据