```
本文基于kafka 0.10.2.1：
```

#### KafkaProducer 例子
首先以一个生产者例子开始:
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
用户在向Kafka 发送数据的时候，只需要三个简单步骤
1. 初始化KafkaProducer 实例
2. 调用 .send() 接口发送数据
3. 调用producer 的flush，然后close

#### KafkaProducer 发送流程
用户调用send() 方法后,接着会调用doSend()方法，源码如下：
``` java
    @Override
    public Future<RecordMetadata> send(ProducerRecord<K, V> record) {
        // 异步向一个 topic 发送数据
        return send(record, null);
    }
    @Override
    public Future<RecordMetadata> send(ProducerRecord<K, V> record, Callback callback) {
        // 向 topic 异步地发送数据，当发送确认后唤起回调函数
        // intercept the record, which can be potentially modified; this method does not throw exceptions
        ProducerRecord<K, V> interceptedRecord = this.interceptors == null ? record : this.interceptors.onSend(record);
        return doSend(interceptedRecord, callback);
    }
    /**
     * Implementation of asynchronously send a record to a topic.
     */
    private Future<RecordMetadata> doSend(ProducerRecord<K, V> record, Callback callback) {
        TopicPartition tp = null;
        try {
            // first make sure the metadata for the topic is available
            // 1.确认数据要发送到的 topic 的 metadata 是可用的
            ClusterAndWaitTime clusterAndWaitTime = waitOnMetadata(record.topic(), record.partition(), maxBlockTimeMs);
            long remainingWaitMs = Math.max(0, maxBlockTimeMs - clusterAndWaitTime.waitedOnMetadataMs);
            Cluster cluster = clusterAndWaitTime.cluster;
            // 2.序列化 record 的 key 和 value
            byte[] serializedKey;
            try {
                serializedKey = keySerializer.serialize(record.topic(), record.key());
            } catch (ClassCastException cce) {
                throw new SerializationException("Can't convert key of class " + record.key().getClass().getName() +
                        " to class " + producerConfig.getClass(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG).getName() +
                        " specified in key.serializer");
            }
            byte[] serializedValue;
            try {
                serializedValue = valueSerializer.serialize(record.topic(), record.value());
            } catch (ClassCastException cce) {
                throw new SerializationException("Can't convert value of class " + record.value().getClass().getName() +
                        " to class " + producerConfig.getClass(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG).getName() +
                        " specified in value.serializer");
            }

            // 3. 获取该 record 的 partition 的值（可以指定,也可以根据算法计算）
            int partition = partition(record, serializedKey, serializedValue, cluster);
            int serializedSize = Records.LOG_OVERHEAD + Record.recordSize(serializedKey, serializedValue);
            ensureValidRecordSize(serializedSize);
            tp = new TopicPartition(record.topic(), partition);
            long timestamp = record.timestamp() == null ? time.milliseconds() : record.timestamp();
            log.trace("Sending record {} with callback {} to topic {} partition {}", record, callback, record.topic(), partition);
            // producer callback will make sure to call both 'callback' and interceptor callback
            Callback interceptCallback = this.interceptors == null ? callback : new InterceptorCallback<>(callback, this.interceptors, tp);
            // 4. 向 accumulator 中追加数据
            RecordAccumulator.RecordAppendResult result = accumulator.append(tp, timestamp, serializedKey, serializedValue, interceptCallback, remainingWaitMs);
            // 5. 如果 batch 已经满了,唤醒 sender 线程发送数据
            if (result.batchIsFull || result.newBatchCreated) {
                log.trace("Waking up the sender since topic {} partition {} is either full or getting a new batch", record.topic(), partition);
                this.sender.wakeup();
            }
            return result.future;
            // handling exceptions and record the errors;
            // for API exceptions return them in the future,
            // for other exceptions throw directly
        } catch (ApiException e) {
            // 忽略这些异常处理代码
        } 
    }
```
doSend 方法，分为了5个步骤：
* 确认topic 的源数据信息（metadata）是可用的
* 序列化record 的key 和 value
* 获取这条记录的partition
* 向RecordAccumulator.RecordAppendResult 中追加这条记录
* 如果当前RecordAccumulator.RecordAppendResult 中的batch满了或者有了一个新的batch，唤醒sender 线程

#### Sender 介绍
###### Sender 初始化
``` java 
    private KafkaProducer(ProducerConfig config, Serializer<K> keySerializer, Serializer<V> valueSerializer) {
        try {
            // 忽略上面代码
            this.sender = new Sender(client,
                    this.metadata,
                    this.accumulator,
                    config.getInt(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION) == 1,
                    config.getInt(ProducerConfig.MAX_REQUEST_SIZE_CONFIG),
                    (short) parseAcks(config.getString(ProducerConfig.ACKS_CONFIG)),
                    config.getInt(ProducerConfig.RETRIES_CONFIG),
                    this.metrics,
                    Time.SYSTEM,
                    this.requestTimeoutMs);
            String ioThreadName = "kafka-producer-network-thread" + (clientId.length() > 0 ? " | " + clientId : "");
            this.ioThread = new KafkaThread(ioThreadName, this.sender, true);
            this.ioThread.start();

            // 忽略下面代码
        } catch (Throwable t) {
        }
    }
```
###### Sender 发送
sender 线程启动后，会调用run() 方法，开始真正的写操作，如下：
``` java
    void run(long now) {
        Cluster cluster = metadata.fetch();
        // get the list of partitions with data ready to send
        // 获取那些已经可以发送的 RecordBatch 对应的 nodes
        RecordAccumulator.ReadyCheckResult result = this.accumulator.ready(cluster, now);

        // if there are any partitions whose leaders are not known yet, force metadata update
        // 如果有 topic-partition 的 leader 是未知的,就强制 metadata 更新
        if (!result.unknownLeaderTopics.isEmpty()) {
            // The set of topics with unknown leader contains topics with leader election pending as well as
            // topics which may have expired. Add the topic again to metadata to ensure it is included
            // and request metadata update, since there are messages to send to the topic.
            for (String topic : result.unknownLeaderTopics)
                this.metadata.add(topic);
            this.metadata.requestUpdate();
        }

        // remove any nodes we aren't ready to send to
        // 如果与node 没有连接（如果可以连接,同时初始化该连接）,就证明该 node 暂时不能发送数据,暂时移除该 node
        Iterator<Node> iter = result.readyNodes.iterator();
        long notReadyTimeout = Long.MAX_VALUE;
        while (iter.hasNext()) {
            Node node = iter.next();
            if (!this.client.ready(node, now)) {
                iter.remove();
                notReadyTimeout = Math.min(notReadyTimeout, this.client.connectionDelay(node, now));
            }
        }

        // create produce requests
        // 返回该 node 对应的所有可以发送的 RecordBatch 组成的 batches（key 是 node.id）,并将 RecordBatch 从对应的 queue 中移除
        Map<Integer, List<RecordBatch>> batches = this.accumulator.drain(cluster,
                                                                         result.readyNodes,
                                                                         this.maxRequestSize,
                                                                         now);
        if (guaranteeMessageOrder) {
            // Mute all the partitions drained
            for (List<RecordBatch> batchList : batches.values()) {
                for (RecordBatch batch : batchList)
                    this.accumulator.mutePartition(batch.topicPartition);
            }
        }

        // 将由于元数据不可用而导致发送超时的 RecordBatch 移除
        List<RecordBatch> expiredBatches = this.accumulator.abortExpiredBatches(this.requestTimeout, now);
        // update sensors
        for (RecordBatch expiredBatch : expiredBatches)
            this.sensors.recordErrors(expiredBatch.topicPartition.topic(), expiredBatch.recordCount);

        sensors.updateProduceRequestMetrics(batches);

        // If we have any nodes that are ready to send + have sendable data, poll with 0 timeout so this can immediately
        // loop and try sending more data. Otherwise, the timeout is determined by nodes that have partitions with data
        // that isn't yet sendable (e.g. lingering, backing off). Note that this specifically does not include nodes
        // with sendable data that aren't ready to send since they would cause busy looping.
        long pollTimeout = Math.min(result.nextReadyCheckDelayMs, notReadyTimeout);
        if (!result.readyNodes.isEmpty()) {
            log.trace("Nodes with data ready to send: {}", result.readyNodes);
            pollTimeout = 0;
        }
        // 发送 RecordBatch
        sendProduceRequests(batches, now);

        // if some partitions are already ready to be sent, the select time would be 0;
        // otherwise if some partition already has some data accumulated but not ready yet,
        // the select time will be the time difference between now and its linger expiry time;
        // otherwise the select time will be the time difference between now and the metadata expiry time;
        // 关于 socket 的一些实际的读写操作（其中包括 meta 信息的更新）
        this.client.poll(pollTimeout, now);
    }
```
Sender.run()的大概流程总共有以下五步：
* 1、accumulator.ready()：遍历所有的 tp（topic-partition），如果其对应的 RecordBatch 可以发送（大小达到batch.size大小或时间达到linger.ms），就将其对应的 leader 选出来，最后会返回一个可以发送 Produce request 的Set<Node>（实际返回的是ReadyCheckResult实例，不过Set<Node>是最主要的成员变量）
* 2、如果发现有 tp 没有 leader，那么这里就调用requestUpdate()方法更新 metadata，实际上还是在第一步对 tp 的遍历中，遇到没有 leader 的 tp 就将其加入到一个叫做unknownLeaderTopics的 set 中，然后会请求这个 tp 的 meta
* 3、accumulator.drain()：遍历每个 leader （第一步中选出）上的所有 tp，如果该 tp 对应的 RecordBatch 不在 backoff 期间（没有重试过，或者重试了但是间隔已经达到了 retryBackoffMs ），并且加上这个 RecordBatch 其大小不超过 maxSize（一个 request 的最大限制，默认为 1MB），那么就把这个 RecordBatch 添加 list 中，最终返回的类型为Map<Integer, List<RecordBatch>>，key 为 leader.id，value 为要发送的 RecordBatch 的列表
* 4、sendProduceRequests()：发送 Produce 请求，从图中，可以看出，这个方法会调用NetworkClient.send()来发送 clientRequest
* 5、关于 socket 的 IO 操作都是在这个方法进行的，它还是调用 Selector 进行的相应操作

###### NetworkClient.poll()
这个方法也是一个非常重要的方法，其作用简单来说有三点：
* 如果需要更新 Metadata，那么就发送 Metadata 请求；
* 调用 Selector 进行相应的 IO 操作；
* 处理 Server 端的 response 及一些其他的操作。

具体源码如下：
``` java
    @Override
    public List<ClientResponse> poll(long timeout, long now) {
        // note: Step1 判断是否需要更新 meta,如果需要就更新（请求更新 metadata 的地方）
        long metadataTimeout = metadataUpdater.maybeUpdate(now);
        try {
            // note: Step2 调用 Selector.poll() 进行 socket 相关的 IO 操作
            this.selector.poll(Utils.min(timeout, metadataTimeout, requestTimeoutMs));
        } catch (IOException e) {
            log.error("Unexpected error during I/O", e);
        }

        // process completed actions
        // note: Step3 处理完成后的操作
        long updatedNow = this.time.milliseconds();
        List<ClientResponse> responses = new ArrayList<>();
        handleAbortedSends(responses);
        // note: 处理已经完成的 send（不需要 response 的 request,如 send）
        handleCompletedSends(responses, updatedNow);
        // note: 处理从 server 端接收到 Receive（如 Metadata 请求）
        handleCompletedReceives(responses, updatedNow);
        // note: 处理连接失败那些连接,重新请求 meta
        handleDisconnections(responses, updatedNow);
        // note: 处理新建立的那些连接（还不能发送请求,比如:还未认证）
        handleConnections();
        handleInitiateApiVersionRequests(updatedNow);
        handleTimedOutRequests(responses, updatedNow);

        // invoke callbacks
        for (ClientResponse response : responses) {
            try {
                response.onComplete();
            } catch (Exception e) {
                log.error("Uncaught error in request completion:", e);
            }
        }

        return responses;
    }
```