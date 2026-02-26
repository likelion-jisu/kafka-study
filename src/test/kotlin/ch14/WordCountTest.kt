package ch14

import KafkaBootStrap
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.streams.*
import org.apache.kafka.streams.kstream.KStream
import org.apache.kafka.streams.processor.PunctuationType
import org.apache.kafka.streams.processor.api.Processor
import org.apache.kafka.streams.processor.api.ProcessorContext
import org.apache.kafka.streams.processor.api.ProcessorSupplier
import org.apache.kafka.streams.processor.api.Record
import org.apache.kafka.streams.state.KeyValueStore
import org.apache.kafka.streams.state.StoreBuilder
import org.apache.kafka.streams.state.Stores
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.time.Duration
import java.util.*
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.regex.Pattern

/*
 * dsl 방식과 processor 방식의 출력 차이 (and key 에 대해서만 얘기하는 것으로 단순화한다.)
 * dsl
 *   > key=and value=12
 * processor
 *   > key=and value=1
 *   > key=and value=3
 *   > key=and value=3
 *   > key=and value=3
 *
 * 검토 1. 왜 dsl 은 and 에 대해서 하나의 레코드로 출력이 되는데 processor 는 여러개의 레코드로 출력이 되나?
 * 이유는 dsl 은 map 메서드에서 key 를 바꿈으로 인해서 groupByKey 시점에 리파티션 토픽을 자동으로 생성한다.
 * 이후 count 집계 시 and 는 같은 파티션에서 집계되므로 12로 출력이 되고 processor 는 각 파티션마다 task 가 생성이 되고 task 마다 집계가 되므로 4개의 레코드가 출력된다.
 *
 * 검토 2. processor 에서는 일부 count 가 누락이 되는 경우가 보이는데 왜 그런가?
 * 이유는 방출 스케줄 조건이 STREAM_TIME 이어서다. 이건 스트림 소스에 새 메세지가 도착해야 방출이 된다.
 * 위에서 value 가 1 인 것은 아직 방출되지 않은 상태가 있는 것으로 새 메세지가 오면 시각을 확인해서 방출이 될 수 있다.
 * 스트림을 닫기 전에 남아있는 미방출 상태를 다 방출하는 기능은 없다.
 * 메인 쓰레드가 5초를 대기하고 있는데 이 시간 내에 다 방출하고자 한다면 STREAM_TIME 을 WALL_CLOCK_TIME 으로 변경해야한다.
 * 이 때 매 주기마다 방출이 발생하므로 변경된 키만 방출하고 싶다면 dirty tracking 을 추가하면 된다.
 *
 * 검토 3. processor 는 주기적으로 방출하는 스케줄 기능이 있는데 dsl 은 그럼 언제 방출이 되는건가? 왜 마지막 상태만 방출된 것처럼 출력이 될까?
 * 기본적으로 dsl 은 레코드가 들어올 때마다 업데이트하고 즉시 업데이트를 방출한다. 하지만 KTable 은 내부적으로 캐시를 갖고 있고 특정 조건이 맞으면 flush 로 방출하게 된다.
 * STATESTORE_CACHE_MAX_BYTES_CONFIG 를 0 으로 하게 되면 내부 캐시가 비활성화 되고 중간값이 모두 방출된다.
 * COMMIT_INTERVAL_MS_CONFIG 는 커밋 주기로 커밋이 발생할 때에도 방출이 된다.
 */
class WordCountTest {
    private lateinit var kafka: KafkaBootStrap
    private lateinit var props: Properties
    private val sourceTopic = "wordcount-input"
    private val sinkTopic = "wordcount-output"
    private val builder = StreamsBuilder()
    private val partition = 4
    private lateinit var producer: KafkaProducer<String, String>
    private lateinit var consumers: List<KafkaConsumer<String, String>>
    private lateinit var consumerThreads: ExecutorService
    private lateinit var printExecutor: ExecutorService

    @BeforeEach
    fun setup() {
        printExecutor = Executors.newSingleThreadExecutor()
        kafka = KafkaBootStrap()
        kafka.start()
        props = Properties().apply {
            put(StreamsConfig.APPLICATION_ID_CONFIG, "wordcount")
            put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.bootstrapServers())
            put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().javaClass.name)
            put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().javaClass.name)
            // 캐시 비활성화 → 중간값 전부 emit
//            put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0)

            // 커밋 주기 조정 (기본 30초)
//            put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 10)

            put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
        }
        kafka.createTopic(sourceTopic, partition)
        kafka.createTopic(sinkTopic, partition)
        producer = kafka.createProducer()
        consumerThreads = Executors.newFixedThreadPool(partition)
        consumers = List(partition) {
            kafka.createConsumer().also { consumer ->
                consumer.subscribe(listOf(sinkTopic))
                consumerThreads.submit {
                    while (true) {
                        val records = consumer.poll(java.time.Duration.ofMillis(100))
                        if (!records.isEmpty) {
                            val output = buildString {
                                appendLine("[${Thread.currentThread()}] Consumer-$it Polled ${records.count()} records")
                                records.forEach { record ->
                                    appendLine("  key=${record.key()}, value=${record.value()}")
                                }
                            }
                            printExecutor.submit { print(output) }
                        }
                    }
                }
            }
        }
        repeat(partition) { key ->
            producer.send(ProducerRecord(sourceTopic, "key-$key", "key$key and the value1"))
            producer.send(ProducerRecord(sourceTopic, "key-$key", "key$key and the value2"))
            producer.send(ProducerRecord(sourceTopic, "key-$key", "key$key and the value3"))
        }
    }

    @AfterEach
    fun teardown() {
        printExecutor.close()
        producer.close()
        consumerThreads.shutdown()
        kafka.stop()
    }

    @Test
    fun dsl() {
        val source: KStream<String, String> = builder.stream(sourceTopic)

        val pattern: Pattern = Pattern.compile("\\W+")
        val counts = source.flatMapValues { v -> pattern.split(v.lowercase()).toList() }
            .map { _, v -> KeyValue(v, v) }
            .filter { _, v -> v != "the" }
            .groupByKey()
            .count()
            .mapValues { _, v -> v.toString() }
            .toStream()
        counts.to(sinkTopic)

        val streams = KafkaStreams(builder.build(), props)

        // This is for reset to work. Don't use in production - it causes the app to re-load the state from Kafka on every start
        streams.cleanUp()

        streams.start()

        // usually the stream application would be running forever,
        // in this example we just let it run for some time and stop since the input data is finite.
        Thread.sleep(5000L)

        streams.close()
    }

    @Test
    fun processor() {
        val topology = Topology()
            .addSource("Source", sourceTopic)
            .addProcessor(
                "Process",
                object : ProcessorSupplier<String, String, String, String> {
                    override fun get(): Processor<String, String, String, String> {
                        return WordCountProcessor()
                    }

                    override fun stores(): Set<StoreBuilder<*>> {
                        val countsStoreBuilder: StoreBuilder<KeyValueStore<String, Int>> =
                            Stores.keyValueStoreBuilder(
                                Stores.inMemoryKeyValueStore("Counts"),
                                Serdes.String(),
                                Serdes.Integer()
                            )
                        return setOf(countsStoreBuilder)
                    }
                },
                "Source"
            )
            .addSink("Sink", sinkTopic, "Process")

        val streams = KafkaStreams(topology, props)

        // This is for reset to work. Don't use in production - it causes the app to re-load the state from Kafka on every start
        streams.cleanUp()

        streams.start()

        // usually the stream application would be running forever,
        // in this example we just let it run for some time and stop since the input data is finite.
        Thread.sleep(5000L)

        streams.close()
    }

    class WordCountProcessor : Processor<String, String, String, String> {
        private lateinit var kvStore: KeyValueStore<String, Int>
        val pattern: Pattern = Pattern.compile("\\W+")

        override fun init(context: ProcessorContext<String, String>) {
            context.schedule(Duration.ofSeconds(1), PunctuationType.STREAM_TIME) { timestamp ->
                kvStore.all().use { iter ->
                    while (iter.hasNext()) {
                        val entry = iter.next()
                        context.forward(Record(entry.key, entry.value.toString(), timestamp))
                    }
                }
            }
            kvStore = context.getStateStore("Counts")
        }

        override fun process(record: Record<String, String>) {
            val words = pattern.split(record.value().lowercase()).filterNot { it == "the" }

            for (word in words) {
                val oldValue = kvStore.get(word)
                kvStore.put(word, (oldValue ?: 0) + 1)
            }
        }

        override fun close() {
            // close any resources managed by this processor
            // Note: Do not close any StateStores as these are managed by the library
        }
    }
}