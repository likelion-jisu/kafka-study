package ch5

import KafkaBootStrap
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.OffsetSpec
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.TopicPartition
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import java.time.Duration
import kotlin.test.assertEquals
import kotlin.test.assertTrue

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class AdminClientOffsetTest {
    private lateinit var kafka: KafkaBootStrap
    private lateinit var adminClient: AdminClient

    @BeforeAll
    fun setup() {
        kafka = KafkaBootStrap()
        kafka.start()

        // AdminClient 생성
        adminClient =
            AdminClient.create(
                mapOf(
                    "bootstrap.servers" to kafka.bootstrapServers(),
                    "client.id" to "test-admin-client",
                    "request.timeout.ms" to "5000",
                    /**
                     * resolve_canonical_bootstrap_servers_only: DNS 별칭을 사용하는 경우.
                     * DNS 별칭을 펼치기 때문에 DNS 별칭에 포함된 모든 브로커 이름을 일일이 부트스트랩 서버 목록에 넣어둔 것과 동일하게 작동한다.
                     * use_all_dns_ips: DNS 별칭이 여러 IP를 반환하는 경우, 클라이언트가 모두 시도한다.
                     */
                    "client.dns.lookup" to "use_all_dns_ips",
                ),
            )
    }

    @AfterAll
    fun teardown() {
        adminClient.close()
        kafka.stop()
    }

    @Test
    fun `Consumer Group Offset을 earliest로 리셋 - 처음부터 재처리`() {
        // Given - 메시지 생성
        val topic = "reset-to-earliest-topic"
        kafka.createTopic(topic, 3, 1)

        val producer = kafka.createProducer()
        repeat(100) { i ->
            producer.send(
                ProducerRecord(
                    topic,
                    i % 3,
                    "key-$i",
                    "value-$i",
                ),
            )
        }
        producer.flush()
        producer.close()

        val groupId = "reset-to-earliest-group"
        val consumer = kafka.createConsumer(groupId = groupId)
        consumer.subscribe(listOf(topic))

        // 일부 메시지 소비
        repeat(5) {
            consumer.poll(Duration.ofMillis(500))
        }
        consumer.commitSync()

        println("✅ 일부 메시지 소비 완료")

        // Before - 리셋 전 오프셋 확인
        val offsetsBefore =
            adminClient
                .listConsumerGroupOffsets(groupId)
                .partitionsToOffsetAndMetadata()
                .get()

        println("\n📊 리셋 전 Offsets:")
        offsetsBefore.forEach { (partition, offsetMeta) ->
            println("   ${partition.topic()}-${partition.partition()}: ${offsetMeta.offset()}")
        }

        consumer.close() // ⚠️ 오프셋 리셋 전 컨슈머 종료 필수!
        Thread.sleep(1000)

        // When - 모든 파티션을 earliest(0)로 리셋
        val partitions = offsetsBefore.keys
        val offsetsToReset =
            partitions.associateWith {
                OffsetAndMetadata(0L) // earliest = 0
            }

        val result = adminClient.alterConsumerGroupOffsets(groupId, offsetsToReset)
        result.all().get()

        // Then - 리셋 후 오프셋 확인
        val offsetsAfter =
            adminClient
                .listConsumerGroupOffsets(groupId)
                .partitionsToOffsetAndMetadata()
                .get()

        println("\n🔄 리셋 후 Offsets:")
        offsetsAfter.forEach { (partition, offsetMeta) ->
            println("   ${partition.topic()}-${partition.partition()}: ${offsetMeta.offset()}")
            assertEquals(0L, offsetMeta.offset())
        }

        println("\n✅ 모든 파티션이 earliest로 리셋 완료!")
        println("   다음 컨슈머 시작 시 처음부터 재처리됩니다.")
    }

    @Test
    fun `Consumer Group Offset을 특정 시간으로 리셋 - 시간 기반 재처리`() {
        // Given - 메시지 생성 (시간차를 두고)
        val topic = "reset-by-timestamp-topic"
        kafka.createTopic(topic, 3, 1)

        val producer = kafka.createProducer()

        // 1분 전 메시지 50개
        val oneMinuteAgo = System.currentTimeMillis() - 60_000
        repeat(50) { i ->
            producer.send(
                ProducerRecord(
                    topic,
                    i % 3,
                    oneMinuteAgo + i * 100, // timestamp 설정
                    "key-old-$i",
                    "value-old-$i",
                ),
            )
        }

        Thread.sleep(100)

        // 현재 메시지 50개
        val now = System.currentTimeMillis()
        repeat(50) { i ->
            producer.send(
                ProducerRecord(
                    topic,
                    i % 3,
                    now + i * 100,
                    "key-new-$i",
                    "value-new-$i",
                ),
            )
        }
        producer.flush()
        producer.close()

        val groupId = "reset-by-timestamp-group"
        val consumer = kafka.createConsumer(groupId = groupId)
        consumer.subscribe(listOf(topic))

        // 모두 소비
        repeat(10) {
            consumer.poll(Duration.ofMillis(500))
        }
        consumer.commitSync()
        consumer.close()

        Thread.sleep(1000)

        // When - 30초 전 시점으로 리셋
        val targetTimestamp = System.currentTimeMillis() - 30_000

        // 1. 각 파티션에서 해당 timestamp의 오프셋 찾기
        val partitions = (0..2).map { TopicPartition(topic, it) }.toSet()
        val timestampToSearch = partitions.associateWith { targetTimestamp }

        val offsetsForTimestamp =
            adminClient
                .listOffsets(
                    timestampToSearch.mapValues { OffsetSpec.forTimestamp(it.value) },
                ).all()
                .get()

        println("📅 Target Timestamp: $targetTimestamp")
        println("🔍 찾은 Offsets:")

        val offsetsToReset = mutableMapOf<TopicPartition, OffsetAndMetadata>()
        offsetsForTimestamp.forEach { (partition, listOffsetResult) ->
            val offset = listOffsetResult.offset()
            println("   ${partition.topic()}-${partition.partition()}: offset=$offset, timestamp=${listOffsetResult.timestamp()}")
            offsetsToReset[partition] = OffsetAndMetadata(offset)
        }

        // 2. 찾은 오프셋으로 리셋
        val result = adminClient.alterConsumerGroupOffsets(groupId, offsetsToReset)
        result.all().get()

        // Then
        val resetOffsets =
            adminClient
                .listConsumerGroupOffsets(groupId)
                .partitionsToOffsetAndMetadata()
                .get()

        println("\n🔄 리셋 완료:")
        resetOffsets.forEach { (partition, offsetMeta) ->
            println("   ${partition.topic()}-${partition.partition()}: ${offsetMeta.offset()}")
        }

        println("\n✅ 30초 전 시점으로 리셋 완료!")
        println("   해당 시점 이후의 메시지만 재처리됩니다.")
    }

    @Test
    fun `Consumer Group Offset을 latest로 리셋 - 누적된 메시지 스킵`() {
        // Given - 대량의 메시지 생성
        val topic = "reset-to-latest-topic"
        kafka.createTopic(topic, 3, 1)

        val producer = kafka.createProducer()
        repeat(1000) { i ->
            producer.send(
                ProducerRecord(
                    topic,
                    i % 3,
                    "key-$i",
                    "value-$i",
                ),
            )
        }
        producer.flush()
        producer.close()

        // Consumer Group 생성 (아무것도 소비 안함)
        val groupId = "reset-to-latest-group"
        val consumer = kafka.createConsumer(groupId = groupId)
        consumer.subscribe(listOf(topic))
        consumer.poll(Duration.ofMillis(100)) // 그룹만 생성
        consumer.commitSync()

        println("✅ Consumer Group 생성, 1000개 메시지 누적됨")

        consumer.close()
        Thread.sleep(1000)

        // When - 각 파티션의 latest 오프셋 조회 후 리셋
        val partitions = (0..2).map { TopicPartition(topic, it) }.toSet()

        // 1. 각 파티션의 latest 오프셋 조회
        val latestOffsets =
            adminClient
                .listOffsets(
                    partitions.associateWith { OffsetSpec.latest() },
                ).all()
                .get()

        println("\n📊 Latest Offsets:")
        val offsetsToReset = mutableMapOf<TopicPartition, OffsetAndMetadata>()
        latestOffsets.forEach { (partition, listOffsetResult) ->
            val offset = listOffsetResult.offset()
            println("   ${partition.topic()}-${partition.partition()}: $offset")
            offsetsToReset[partition] = OffsetAndMetadata(offset)
        }

        // 2. Latest 오프셋으로 리셋
        val result = adminClient.alterConsumerGroupOffsets(groupId, offsetsToReset)
        result.all().get()

        // Then - 리셋 확인
        val resetOffsets =
            adminClient
                .listConsumerGroupOffsets(groupId)
                .partitionsToOffsetAndMetadata()
                .get()

        println("\n🔄 리셋 후 Offsets:")
        resetOffsets.forEach { (partition, offsetMeta) ->
            val latestOffset = latestOffsets[partition]?.offset() ?: 0L
            println("   ${partition.topic()}-${partition.partition()}: ${offsetMeta.offset()} (latest: $latestOffset)")
            assertEquals(latestOffset, offsetMeta.offset())
        }

        println("\n✅ 모든 누적 메시지를 스킵하고 latest로 리셋 완료!")
        println("   다음 컨슈머는 새로 들어오는 메시지만 처리합니다.")
    }

    @Test
    fun `Consumer Group Offset 리셋 실무 시나리오 - 장애 복구`() {
        // Given - 정상 메시지 처리 중
        val topic = "production-events"
        kafka.createTopic(topic, 3, 1)

        val producer = kafka.createProducer()
        val groupId = "production-consumer-group"

        // 1. 정상 메시지 100개 발송 및 처리
        repeat(100) { i ->
            producer.send(
                ProducerRecord(
                    topic,
                    i % 3,
                    "normal-$i",
                    "normal-data-$i",
                ),
            )
        }
        producer.flush()

        val consumer = kafka.createConsumer(groupId = groupId)
        consumer.subscribe(listOf(topic))
        repeat(5) { consumer.poll(Duration.ofMillis(500)) }
        consumer.commitSync()

        val checkpointOffsets =
            adminClient
                .listConsumerGroupOffsets(groupId)
                .partitionsToOffsetAndMetadata()
                .get()

        println("✅ 정상 처리 완료 - Checkpoint 저장")
        println("📍 Checkpoint Offsets:")
        checkpointOffsets.forEach { (partition, offsetMeta) ->
            println("   ${partition.topic()}-${partition.partition()}: ${offsetMeta.offset()}")
        }

        // 2. 문제가 있는 메시지 50개 발송 (예: 잘못된 데이터)
        Thread.sleep(100)
        repeat(50) { i ->
            producer.send(
                ProducerRecord(
                    topic,
                    i % 3,
                    "bad-$i",
                    "corrupted-data-$i", // 문제가 있는 데이터
                ),
            )
        }
        producer.flush()
        producer.close()

        // 3. 문제 데이터 처리 중 장애 발생 시뮬레이션
        repeat(3) { consumer.poll(Duration.ofMillis(500)) }
        consumer.commitSync() // 잘못된 데이터까지 처리됨

        println("\n❌ 문제 발생! 잘못된 데이터 처리됨")

        consumer.close()
        Thread.sleep(1000)

        // When - Checkpoint 시점으로 롤백 (재처리)
        println("\n🔄 Checkpoint 시점으로 롤백 시작...")

        val result = adminClient.alterConsumerGroupOffsets(groupId, checkpointOffsets)
        result.all().get()

        // Then - 롤백 확인
        val rolledBackOffsets =
            adminClient
                .listConsumerGroupOffsets(groupId)
                .partitionsToOffsetAndMetadata()
                .get()

        println("\n✅ 롤백 완료:")
        rolledBackOffsets.forEach { (partition, offsetMeta) ->
            val checkpointOffset = checkpointOffsets[partition]?.offset() ?: 0L
            println("   ${partition.topic()}-${partition.partition()}: ${offsetMeta.offset()} (checkpoint: $checkpointOffset)")
            assertEquals(checkpointOffset, offsetMeta.offset())
        }

        println("\n💡 실무 활용:")
        println("   1. 정상 처리 시점의 오프셋을 별도 저장 (DB, Redis 등)")
        println("   2. 장애 발생 시 해당 시점으로 롤백")
        println("   3. 문제 수정 후 재처리")
        println("   4. 멱등성(idempotency) 보장 필수!")
    }

    @Test
    fun `특정 파티션만 선택적으로 리셋`() {
        // Given
        val topic = "selective-reset-topic"
        kafka.createTopic(topic, 5, 1)

        val producer = kafka.createProducer()
        repeat(100) { i ->
            producer.send(
                ProducerRecord(
                    topic,
                    i % 5,
                    "key-$i",
                    "value-$i",
                ),
            )
        }
        producer.flush()
        producer.close()

        val groupId = "selective-reset-group"
        val consumer = kafka.createConsumer(groupId = groupId)
        consumer.subscribe(listOf(topic))
        repeat(5) { consumer.poll(Duration.ofMillis(500)) }
        consumer.commitSync()
        consumer.close()

        Thread.sleep(1000)

        // When - 파티션 0, 2만 earliest로 리셋 (파티션 1, 3, 4는 유지)
        val partitionsToReset =
            listOf(
                TopicPartition(topic, 0),
                TopicPartition(topic, 2),
            )

        val offsetsToReset =
            partitionsToReset.associateWith {
                OffsetAndMetadata(0L)
            }

        println("🎯 파티션 0, 2만 리셋 예정")

        val result = adminClient.alterConsumerGroupOffsets(groupId, offsetsToReset)
        result.all().get()

        // Then
        val allOffsets =
            adminClient
                .listConsumerGroupOffsets(groupId)
                .partitionsToOffsetAndMetadata()
                .get()

        println("\n📊 전체 파티션 Offsets:")
        allOffsets.toSortedMap(compareBy { it.partition() }).forEach { (partition, offsetMeta) ->
            val status = if (partition.partition() in listOf(0, 2)) "🔄 리셋됨" else "✅ 유지됨"
            println("   Partition ${partition.partition()}: ${offsetMeta.offset()} $status")
        }

        // 검증
        assertEquals(0L, allOffsets[TopicPartition(topic, 0)]?.offset())
        assertEquals(0L, allOffsets[TopicPartition(topic, 2)]?.offset())
        assertTrue((allOffsets[TopicPartition(topic, 1)]?.offset() ?: 0L) > 0L)

        println("\n✅ 선택적 리셋 완료!")
        println("   💡 특정 파티션에만 문제가 있을 때 유용합니다.")
    }
}
