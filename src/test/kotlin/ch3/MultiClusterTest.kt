package ch3

import KafkaBootStrap
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.StringSerializer
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.util.*
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors

class MultiClusterTest {
    private lateinit var kafka1: KafkaBootStrap
    private lateinit var kafka2: KafkaBootStrap
    private val partition = 4
    private val topic = "test-topic"
    private lateinit var producer: KafkaProducer<String, String>
    private lateinit var consumers1: List<KafkaConsumer<String, String>>
    private val executorService1: ExecutorService = Executors.newFixedThreadPool(partition)
    private lateinit var consumers2: List<KafkaConsumer<String, String>>
    private val executorService2: ExecutorService = Executors.newFixedThreadPool(partition)
    private var cluster = 0

    @BeforeEach
    fun setUp() {
        kafka1 = KafkaBootStrap()
        kafka1.start()
        kafka1.createTopic(topic, 4, 1)
        kafka2 = KafkaBootStrap()
        kafka2.start()
        kafka2.createTopic(topic, 4, 1)
        val bootstrapServers = listOf(kafka1.bootstrapServers(), kafka2.bootstrapServers()).joinToString(",")
        producer = Properties().apply {
            setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
            setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
            setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
            setProperty(ProducerConfig.CLIENT_ID_CONFIG, "test-producer")
        }.let {
            KafkaProducer(it)
        }
        consumers1 = List(partition) {
            kafka1.createConsumer().also { consumer ->
                consumer.subscribe(listOf(topic))
                executorService1.submit {
                    while (true) {
                        val records = consumer.poll(java.time.Duration.ofMillis(100))
                        if (!records.isEmpty) {
                            cluster = 1
                            println("[Cluster1 - ${Thread.currentThread()}] Consumer-$it Polled ${records.count()} records")
                            records.forEach { record ->
                                println("  key=${record.key()}, value=${record.value()}")
                            }
                        }
                    }
                }
            }
        }
        consumers2 = List(partition) {
            kafka2.createConsumer().also { consumer ->
                consumer.subscribe(listOf(topic))
                executorService2.submit {
                    while (true) {
                        val records = consumer.poll(java.time.Duration.ofMillis(100))
                        if (!records.isEmpty) {
                            cluster = 2
                            println("[Cluster2 - ${Thread.currentThread()}] Consumer-$it Polled ${records.count()} records")
                            records.forEach { record ->
                                println("  key=${record.key()}, value=${record.value()}")
                            }
                        }
                    }
                }
            }
        }
    }

    /**
     * 멀티 클러스터 환경에서 하나의 클러스터가 다운되었을 때 다른 클러스터로 페일오버 되는지 테스트
     * 한 클러스터 다운 후 fallback 이 정상적으로 된다. 이는 연결이 끊김으로써 재연결을 시도하면서 다른 클러스터로 부트스트래핑이 되기 때문이다.
     * 다만 이런 경우를 제외하고는 클러스터 정보를 굳이 바꾸지 않는 것으로 보인다.
     */
    @Test
    fun `fallback test`() {
        repeat(10) { index ->
            producer.send(ProducerRecord(topic, "[before] key-$index", "[before] value-$index")).get()
            Thread.sleep(2)
        }
        Thread.sleep(500)

        if (cluster == 1) {
            kafka1.stop()
        } else if (cluster == 2) {
            kafka2.stop()
        } else {
            throw IllegalStateException("No cluster consumed messages")
        }
        Thread.sleep(1000)

        repeat(10) { index ->
            producer.send(ProducerRecord(topic, "[after] key-$index", "[after] value-$index")).get()
            Thread.sleep(2)
        }
        Thread.sleep(500)
    }
}
