import org.apache.kafka.clients.producer.ProducerRecord
import org.junit.jupiter.api.Test
import java.time.Duration

class SampleTest {
    @Test
    fun test() {
        val kafka = KafkaBootStrap()
        kafka.start()
        val topic = "test"
        kafka.createTopic(topic, 4, 1)
        val producer = kafka.createProducer()
        val consumer = kafka.createConsumer()
        consumer.subscribe(listOf(topic))

        producer.send(ProducerRecord(topic, "key", "value"))
        consumer.poll(Duration.ofSeconds(1)).forEach {
            println("Consumed record: key=${it.key()}, value=${it.value()}")
        }
        producer.close()
        consumer.close()
        kafka.stop()
    }
}