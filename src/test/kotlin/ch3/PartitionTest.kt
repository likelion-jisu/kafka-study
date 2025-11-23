package ch3

import KafkaBootStrap
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors

class PartitionTest {
    private lateinit var kafka: KafkaBootStrap
    private lateinit var producer: KafkaProducer<String, String>
    private lateinit var consumers: List<KafkaConsumer<String, String>>
    private val partition = 4
    private val topic = "test-topic"
    private val executorService: ExecutorService = Executors.newFixedThreadPool(partition)

    @BeforeEach
    fun setUp() {
        kafka = KafkaBootStrap()
        kafka.start()
        kafka.createTopic(topic, partition, 1)
        consumers = List(partition) {
            kafka.createConsumer().also { consumer ->
                consumer.subscribe(listOf(topic))
                executorService.submit {
                    while (true) {
                        val records = consumer.poll(java.time.Duration.ofMillis(100))
                        println("[${Thread.currentThread()}] Consumer-$it Polled ${records.count()} records")
                        records.forEach { record ->
                            println("  timestmakp=${record.timestamp()} ,key=${record.key()}, value=${record.value()}, partition=${record.partition()}")
                            record.timestampType()
                        }
                    }
                }
            }
        }
    }

    @AfterEach
    fun tearDown() {
        producer.close()
        consumers.forEach { it.wakeup() }
        kafka.stop()
    }

    @Test
    fun `no key - sticky partitioning`() {
        producer = kafka.createProducer()
        repeat(10) { index ->
            producer.send(org.apache.kafka.clients.producer.ProducerRecord(topic, null, "value-$index"))
            Thread.sleep(2)
        }
        Thread.sleep(1000)
    }

    @Test
    fun `with key - key based partitioning`() {
        producer = kafka.createProducer()
        repeat(10) { index ->
            producer.send(org.apache.kafka.clients.producer.ProducerRecord(topic, "key-$index", "value-$index"))
            Thread.sleep(2)
        }
        Thread.sleep(1000)
    }

    /**
     * linger.ms 설정으로 배치 전송 시간 조절하기
     * linger.ms 를 낮게 설정할 경우 배치 전송은 늘어나지만 파티션 초기화가 되지는 않는다.
     * BuiltinPartitioner 의 updatePartitionInfo 의 주석 설명을 보면 더 자세한 설명이 나와있다.
     */
    @Test
    fun `set linger`() {
        producer = kafka.createProducer(
            mapOf(
                ProducerConfig.LINGER_MS_CONFIG to 5
            )
        )
        repeat(10) { index ->
            producer.send(org.apache.kafka.clients.producer.ProducerRecord(topic, null, "value-$index"))
            Thread.sleep(2)
        }
        Thread.sleep(1000)
    }
}