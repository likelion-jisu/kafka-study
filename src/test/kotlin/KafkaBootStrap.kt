import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import org.testcontainers.kafka.KafkaContainer
import java.util.*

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

    fun createConsumer(): KafkaConsumer<String, String> {
        return Properties().apply {
            setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.bootstrapServers)
            setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
            setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
            setProperty(ConsumerConfig.GROUP_ID_CONFIG, "test-consumer-group")
            setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
        }.let {
            KafkaConsumer(it)
        }
    }

    fun stop() {
        adminClient.close()
        kafkaContainer.stop()
    }
}