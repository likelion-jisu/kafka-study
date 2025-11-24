import io.confluent.parallelconsumer.ParallelConsumerOptions
import io.confluent.parallelconsumer.ParallelConsumerOptions.ProcessingOrder
import io.confluent.parallelconsumer.ParallelStreamProcessor
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import org.testcontainers.kafka.KafkaContainer
import java.util.Properties

class KafkaBootStrap {
    private val kafkaContainer = KafkaContainer("apache/kafka")
    private lateinit var adminClient: AdminClient

    fun start() {
        kafkaContainer.start()
        adminClient = AdminClient.create(
            mapOf(
                "bootstrap.servers" to kafkaContainer.bootstrapServers
            )
        )
    }

    fun bootstrapServers(): String {
        return kafkaContainer.bootstrapServers
    }

    fun createTopic(topic: String, partitions: Int = 1, replicationFactor: Short = 1) {
        val newTopic = NewTopic(topic, partitions, replicationFactor)
        adminClient.createTopics(listOf(newTopic)).all().get()
    }

    fun createProducer(
        props: Map<String, Any> = emptyMap()
    ): KafkaProducer<String, String> {
        return Properties().apply {
            setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.bootstrapServers)
            setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
            setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
            setProperty(ProducerConfig.CLIENT_ID_CONFIG, "test-producer")
            putAll(props)
        }.let {
            KafkaProducer(it)
        }
    }

    fun createConsumer(groupId: String = "test-consumer-group"): KafkaConsumer<String, String> {
        return Properties().apply {
            setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.bootstrapServers)
            setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
            setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
            setProperty(ConsumerConfig.GROUP_ID_CONFIG, groupId)
            setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
            setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false")
        }.let {
            KafkaConsumer(it)
        }
    }

    fun createParallelConsumer(
        topics: List<String>,
        groupId: String = "parallel-consumer-group",
        ordering: ProcessingOrder = ProcessingOrder.KEY,
        maxConcurrency: Int = 10
    ): ParallelStreamProcessor<String, String> {
        val consumer = Properties().apply {
            setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.bootstrapServers)
            setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
            setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
            setProperty(ConsumerConfig.GROUP_ID_CONFIG, groupId)
            setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
            setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false")
        }.let {
            KafkaConsumer<String, String>(it)
        }

        val options = ParallelConsumerOptions.builder<String, String>()
            .consumer(consumer)
            .ordering(ordering)
            .maxConcurrency(maxConcurrency)
            .build()

        val parallelConsumer = ParallelStreamProcessor.createEosStreamProcessor(options)
        parallelConsumer.subscribe(topics)

        return parallelConsumer
    }

    fun stop() {
        adminClient.close()
        kafkaContainer.stop()
    }
}