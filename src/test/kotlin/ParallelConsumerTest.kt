import io.confluent.parallelconsumer.ParallelConsumerOptions.ProcessingOrder
import org.apache.kafka.clients.producer.ProducerRecord
import org.junit.jupiter.api.*
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ParallelConsumerTest {
    private lateinit var kafka: KafkaBootStrap

    @BeforeAll
    fun setup() {
        kafka = KafkaBootStrap()
        kafka.start()
    }

    @AfterAll
    fun teardown() {
        kafka.stop()
    }

    @Test
    fun `기본 Parallel Consumer 동작 테스트`() {
        val topic = "basic-test"
        kafka.createTopic(topic, 4, 1)

        val producer = kafka.createProducer()
        val parallelConsumer = kafka.createParallelConsumer(
            topics = listOf(topic),
            groupId = "basic-test-group"
        )

        val messageCount = 10
        val latch = CountDownLatch(messageCount)
        val consumedMessages = ConcurrentHashMap<String, String>()

        // Consumer 시작
        parallelConsumer.poll { context ->
            val record = context.singleConsumerRecord
            consumedMessages[record.key()] = record.value()
            println("[${Thread.currentThread().name}] Consumed: key=${record.key()}, value=${record.value()}")
            latch.countDown()
        }

        // 메시지 발송
        repeat(messageCount) { i ->
            producer.send(ProducerRecord(topic, "key-$i", "value-$i"))
        }
        producer.flush()

        // 대기 및 검증
        val completed = latch.await(10, TimeUnit.SECONDS)

        parallelConsumer.close()
        producer.close()

        assertTrue(completed, "모든 메시지가 처리되어야 함")
        assertEquals(messageCount, consumedMessages.size)
    }

    @Test
    fun `KEY 순서 보장 테스트 - 같은 키는 순차 처리`() {
        val topic = "key-ordering-test"
        kafka.createTopic(topic, 4, 1)

        val producer = kafka.createProducer()
        val parallelConsumer = kafka.createParallelConsumer(
            topics = listOf(topic),
            groupId = "key-ordering-group",
            ordering = ProcessingOrder.KEY,
            maxConcurrency = 10
        )

        val messageCount = 20
        val latch = CountDownLatch(messageCount)

        // 키별 처리 순서 추적
        val keyProcessingOrder = ConcurrentHashMap<String, MutableList<Int>>()

        parallelConsumer.poll { context ->
            val record = context.singleConsumerRecord
            val key = record.key()
            val seq = record.value().substringAfter("-").toInt()

            keyProcessingOrder.computeIfAbsent(key) { mutableListOf() }.add(seq)

            // 처리 시간 시뮬레이션
            Thread.sleep(50)

            println("[${Thread.currentThread().name}] key=$key, seq=$seq")
            latch.countDown()
        }

        // 같은 키로 여러 메시지 발송 (순서대로)
        listOf("A", "B", "C", "D").forEach { key ->
            repeat(5) { seq ->
                producer.send(ProducerRecord(topic, key, "msg-$seq"))
            }
        }
        producer.flush()

        latch.await(30, TimeUnit.SECONDS)

        parallelConsumer.close()
        producer.close()

        // 검증: 각 키 내에서는 순서가 보장되어야 함
        keyProcessingOrder.forEach { (key, order) ->
            println("Key $key processing order: $order")
            val sorted = order.sorted()
            assertEquals(sorted, order, "Key $key 의 처리 순서가 보장되어야 함")
        }
    }

    @Test
    fun `UNORDERED 모드 - 최대 병렬 처리`() {
        val topic = "unordered-test"
        kafka.createTopic(topic, 2, 1)

        val producer = kafka.createProducer()
        val parallelConsumer = kafka.createParallelConsumer(
            topics = listOf(topic),
            groupId = "unordered-group",
            ordering = ProcessingOrder.UNORDERED,
            maxConcurrency = 20
        )

        val messageCount = 50
        val latch = CountDownLatch(messageCount)
        val concurrentCount = AtomicInteger(0)
        val maxConcurrent = AtomicInteger(0)

        parallelConsumer.poll { context ->
            val current = concurrentCount.incrementAndGet()
            maxConcurrent.updateAndGet { max -> maxOf(max, current) }

            // 처리 시간 시뮬레이션
            Thread.sleep(100)

            concurrentCount.decrementAndGet()
            latch.countDown()
        }

        // 모든 메시지를 같은 키로 발송 (UNORDERED라 병렬 처리됨)
        repeat(messageCount) { i ->
            producer.send(ProducerRecord(topic, "same-key", "value-$i"))
        }
        producer.flush()

        latch.await(30, TimeUnit.SECONDS)

        parallelConsumer.close()
        producer.close()

        println("최대 동시 처리 수: ${maxConcurrent.get()}")
        assertTrue(maxConcurrent.get() > 1, "UNORDERED 모드에서는 병렬 처리되어야 함")
    }

    @Test
    fun `PARTITION 순서 보장 테스트`() {
        val topic = "partition-ordering-test"
        kafka.createTopic(topic, 4, 1)

        val producer = kafka.createProducer()
        val parallelConsumer = kafka.createParallelConsumer(
            topics = listOf(topic),
            groupId = "partition-ordering-group",
            ordering = ProcessingOrder.PARTITION,
            maxConcurrency = 10
        )

        val messageCount = 20
        val latch = CountDownLatch(messageCount)

        // 파티션별 처리 순서 추적
        val partitionProcessingOrder = ConcurrentHashMap<Int, MutableList<Long>>()

        parallelConsumer.poll { context ->
            val record = context.singleConsumerRecord
            val partition = record.partition()
            val offset = record.offset()

            partitionProcessingOrder
                .computeIfAbsent(partition) { mutableListOf() }
                .add(offset)

            Thread.sleep(30)
            println("[${Thread.currentThread().name}] partition=$partition, offset=$offset")
            latch.countDown()
        }

        // 다양한 키로 메시지 발송 (파티션에 분산)
        repeat(messageCount) { i ->
            producer.send(ProducerRecord(topic, "key-$i", "value-$i"))
        }
        producer.flush()

        latch.await(30, TimeUnit.SECONDS)

        parallelConsumer.close()
        producer.close()

        // 검증: 각 파티션 내에서는 오프셋 순서대로 처리되어야 함
        partitionProcessingOrder.forEach { (partition, offsets) ->
            println("Partition $partition processing order: $offsets")
            val sorted = offsets.sorted()
            assertEquals(sorted, offsets, "Partition $partition 의 처리 순서가 보장되어야 함")
        }
    }

    @Test
    fun `Vanilla Consumer vs Parallel Consumer 처리량 비교`() {
        val topic = "throughput-test"
        kafka.createTopic(topic, 4, 1)

        val producer = kafka.createProducer()
        val messageCount = 100
        val processingTimeMs = 50L

        // 메시지 발송
        repeat(messageCount) { i ->
            producer.send(ProducerRecord(topic, "key-${i % 10}", "value-$i"))
        }
        producer.flush()
        producer.close()

        // Vanilla Consumer 테스트
        val vanillaTime = measureTimeMillis {
            val consumer = kafka.createConsumer("vanilla-group")
            consumer.subscribe(listOf(topic))

            var consumed = 0
            while (consumed < messageCount) {
                val records = consumer.poll(java.time.Duration.ofSeconds(1))
                records.forEach { _ ->
                    Thread.sleep(processingTimeMs) // 처리 시뮬레이션
                    consumed++
                }
                consumer.commitSync()
            }
            consumer.close()
        }

        // 다시 메시지 발송 (새 그룹용)
        val producer2 = kafka.createProducer()
        repeat(messageCount) { i ->
            producer2.send(ProducerRecord(topic, "key-${i % 10}", "value-$i"))
        }
        producer2.flush()
        producer2.close()

        // Parallel Consumer 테스트
        val parallelTime = measureTimeMillis {
            val latch = CountDownLatch(messageCount)
            val parallelConsumer = kafka.createParallelConsumer(
                topics = listOf(topic),
                groupId = "parallel-group",
                ordering = ProcessingOrder.KEY,
                maxConcurrency = 20
            )

            parallelConsumer.poll { _ ->
                Thread.sleep(processingTimeMs) // 처리 시뮬레이션
                latch.countDown()
            }

            latch.await(60, TimeUnit.SECONDS)
            parallelConsumer.close()
        }

        println("=".repeat(50))
        println("Vanilla Consumer 처리 시간: ${vanillaTime}ms")
        println("Parallel Consumer 처리 시간: ${parallelTime}ms")
        println("성능 향상: ${vanillaTime.toDouble() / parallelTime}배")
        println("=".repeat(50))

        assertTrue(
            parallelTime < vanillaTime,
            "Parallel Consumer가 더 빨라야 함"
        )
    }

    private inline fun measureTimeMillis(block: () -> Unit): Long {
        val start = System.currentTimeMillis()
        block()
        return System.currentTimeMillis() - start
    }
}
