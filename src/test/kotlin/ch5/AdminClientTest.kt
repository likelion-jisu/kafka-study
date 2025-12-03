package ch5

import KafkaBootStrap
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.AlterConfigOp
import org.apache.kafka.clients.admin.ConfigEntry
import org.apache.kafka.clients.admin.ListGroupsOptions
import org.apache.kafka.clients.admin.ListTopicsOptions
import org.apache.kafka.clients.admin.NewPartitions
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.admin.OffsetSpec
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.config.ConfigResource
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import java.time.Duration
import java.util.concurrent.TimeUnit
import kotlin.test.assertEquals
import kotlin.test.assertTrue

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class AdminClientTest {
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
    fun `createTopics - 새로운 토픽 생성하기`() {
        // Given
        val topicName = "user-events"
        val newTopic =
            NewTopic(topicName, 3, 1.toShort()).apply {
                configs(
                    mapOf(
                        "retention.ms" to "604800000", // 7일
                        "compression.type" to "lz4",
                    ),
                )
            }

        // When
        val result = adminClient.createTopics(listOf(newTopic))
        result.all().get(10, TimeUnit.SECONDS)

        // Then
        val topics = adminClient.listTopics().names().get()
        assertTrue(topics.contains(topicName))

        println("✅ Topic '$topicName' 생성 완료 (파티션: 3, 복제본: 1)")
    }

    @Test
    fun `Topic 목록 조회 - 클러스터의 모든 토픽 확인`() {
        // Given - 여러 토픽 생성
        val topics =
            listOf(
                NewTopic("order-events", 10, 1.toShort()),
                NewTopic("payment-events", 5, 1.toShort()),
                NewTopic("notification-events", 3, 1.toShort()),
            )
        adminClient.createTopics(topics).all().get()

        // When - 토픽 목록 조회
        val listResult =
            adminClient.listTopics(
                ListTopicsOptions().apply {
                    listInternal(false) // internal 토픽 제외
                },
            )
        val topicNames = listResult.names().get()
        val topicDescriptions = adminClient.describeTopics(topicNames).allTopicNames().get()

        // Then
        assertTrue(topicNames.size >= 3)
        println("📊 Topic 목록 (${topicNames.size}개):")
        topicDescriptions.forEach { (name, description) ->
            if (name in listOf("order-events", "payment-events", "notification-events")) {
                println("  - Topic: $name")
                println("    Partitions: ${description.partitions().size}")
                println("    Replication Factor: ${description.partitions().first().replicas().size}")
            }
        }
    }

    @Test
    fun `incrementalAlterConfigs - 토픽 설정 동적 변경`() {
        // Given
        val topicName = "high-volume-topic"
        adminClient.createTopics(listOf(NewTopic(topicName, 10, 1.toShort()))).all().get()

        val configResource = ConfigResource(ConfigResource.Type.TOPIC, topicName)

        // When - 기존 설정 조회
        val currentConfigs =
            adminClient
                .describeConfigs(listOf(configResource))
                .all()
                .get()[configResource]

        println("🔍 현재 설정:")
        currentConfigs?.entries()?.forEach { entry ->
            if (entry.name() in listOf("retention.ms", "compression.type", "max.message.bytes")) {
                println("   ${entry.name()} = ${entry.value()}")
            }
        }

        // When - 설정 변경 (Incremental 방식)
        val alterConfigs =
            mapOf(
                configResource to
                    listOf(
                        AlterConfigOp(
                            ConfigEntry("retention.ms", "259200000"), // 3일로 변경
                            AlterConfigOp.OpType.SET,
                        ),
                        AlterConfigOp(
                            ConfigEntry("compression.type", "snappy"),
                            AlterConfigOp.OpType.SET,
                        ),
                        AlterConfigOp(
                            ConfigEntry("max.message.bytes", "2097152"), // 2MB
                            AlterConfigOp.OpType.SET,
                        ),
                    ),
            )
        adminClient.incrementalAlterConfigs(alterConfigs).all().get()

        // Then - 변경 확인
        val updatedConfigs =
            adminClient
                .describeConfigs(listOf(configResource))
                .all()
                .get()[configResource]

        println("\n✨ 변경된 설정:")
        updatedConfigs?.entries()?.forEach { entry ->
            if (entry.name() in listOf("retention.ms", "compression.type", "max.message.bytes")) {
                println("   ${entry.name()} = ${entry.value()}")
            }
        }

        val retentionMs = updatedConfigs?.get("retention.ms")?.value()
        assertEquals("259200000", retentionMs)
    }

    @Test
    fun `Consumer Group 조회 - 활성 컨슈머 그룹 확인`() {
        // Given - Consumer 생성 및 실행
        val topic = "consumer-test-topic"
        kafka.createTopic(topic, 3, 1)

        val consumer = kafka.createConsumer(groupId = "test-consumer-group")
        consumer.subscribe(listOf(topic))
        consumer.poll(Duration.ofMillis(100)) // 그룹 초기화

        // When
        Thread.sleep(1000) // Consumer Group 등록 대기
        val listResult = adminClient.listGroups(ListGroupsOptions())
        val groups = listResult.all().get()

        // Then
        println("👥 Consumer Groups (${groups.size}개):")
        groups.forEach { group ->
            val type = group.type().map { it.toString() }.orElse("UNKNOWN")
            val state = group.groupState().map { it.toString() }.orElse("UNKNOWN")
            println("   - ${group.groupId()}: type=$type, state=$state")
        }

        val groupIds = groups.map { it.groupId() }
        assertTrue(groupIds.contains("test-consumer-group"))

        consumer.close()
    }

    @Test
    fun `Consumer Group 상세 조회 - 멤버와 할당 정보`() {
        // Given
        val topic = "detail-test-topic"
        kafka.createTopic(topic, 3, 1)

        val groupId = "detail-test-group"
        val consumer = kafka.createConsumer(groupId = groupId)
        consumer.subscribe(listOf(topic))
        consumer.poll(Duration.ofMillis(100))

        Thread.sleep(1000) // 그룹 안정화 대기

        // When - Consumer Group 상세 정보
        val groupDescription =
            adminClient
                .describeConsumerGroups(listOf(groupId))
                .all()
                .get()[groupId]

        println("📈 Consumer Group: $groupId")
        println("   State: ${groupDescription?.state()}")
        println("   Members: ${groupDescription?.members()?.size ?: 0}")

        groupDescription?.members()?.forEach { member ->
            println("\n   Member ID: ${member.consumerId()}")
            println("   Client ID: ${member.clientId()}")
            println("   Host: ${member.host()}")
            member.assignment().topicPartitions().forEach { tp ->
                println("      - ${tp.topic()}-${tp.partition()}")
            }
        }

        // Then
        assertTrue(groupDescription != null)
        assertTrue(groupDescription.members().isNotEmpty())

        consumer.close()
    }

    @Test
    fun `Consumer Group Offset 조회 - 현재 진행 상황`() {
        // Given - 메시지 발송 및 소비
        val topic = "offset-test-topic"
        kafka.createTopic(topic, 3, 1)

        val producer = kafka.createProducer()
        repeat(30) { i ->
            producer.send(
                ProducerRecord(
                    topic,
                    "key-$i",
                    "value-$i",
                ),
            )
        }
        producer.flush()
        producer.close()

        val groupId = "offset-test-group"
        val consumer = kafka.createConsumer(groupId = groupId)
        consumer.subscribe(listOf(topic))

        // 일부만 소비
        repeat(3) {
            consumer.poll(Duration.ofMillis(1000))
        }
        consumer.commitSync()

        Thread.sleep(500)

        // When - Offset 조회
        val offsets =
            adminClient
                .listConsumerGroupOffsets(groupId)
                .partitionsToOffsetAndMetadata()
                .get()

        println("📊 Partition Offsets:")
        offsets.forEach { (partition, offsetAndMetadata) ->
            println("   ${partition.topic()}-${partition.partition()}: offset=${offsetAndMetadata.offset()}")
        }

        // Then
        assertTrue(offsets.isNotEmpty())

        consumer.close()
    }

    @Test
    fun `Consumer Group Offset 리셋 - 재처리`() {
        // Given - 메시지 생성 및 소비
        val topic = "reset-test-topic"
        kafka.createTopic(topic, 3, 1)

        val producer = kafka.createProducer()
        repeat(30) { i ->
            producer.send(
                ProducerRecord(
                    topic,
                    i % 3, // 파티션 분산
                    "key-$i",
                    "value-$i",
                ),
            )
        }
        producer.flush()
        producer.close()

        val groupId = "reset-test-group"
        val consumer = kafka.createConsumer(groupId = groupId)
        consumer.subscribe(listOf(topic))
        consumer.poll(Duration.ofMillis(1000))
        consumer.commitSync()
        consumer.close() // ⚠️ 오프셋 리셋 전 컨슈머 종료 필수!

        Thread.sleep(1000)

        // When - 오프셋을 0으로 리셋
        val offsetsToReset =
            mapOf(
                TopicPartition(topic, 0) to OffsetAndMetadata(0L),
                TopicPartition(topic, 1) to OffsetAndMetadata(0L),
                TopicPartition(topic, 2) to OffsetAndMetadata(5L), // 파티션 2는 5번째부터
            )

        val result = adminClient.alterConsumerGroupOffsets(groupId, offsetsToReset)
        result.all().get()

        // Then - 리셋 확인
        println("🔄 Offset Reset 완료:")
        offsetsToReset.forEach { (partition, offsetMeta) ->
            println("   ${partition.topic()}-${partition.partition()} -> ${offsetMeta.offset()}")
        }

        val newOffsets =
            adminClient
                .listConsumerGroupOffsets(groupId)
                .partitionsToOffsetAndMetadata()
                .get()

        assertEquals(0L, newOffsets[TopicPartition(topic, 0)]?.offset())
        assertEquals(5L, newOffsets[TopicPartition(topic, 2)]?.offset())

        println("\n⚠️ 주의: 컨슈머 재시작 후 메시지가 중복 처리됩니다!")
    }

    @Test
    fun `Partition 증가 - 스케일 아웃`() {
        // Given
        val topicName = "scalable-topic"
        adminClient.createTopics(listOf(NewTopic(topicName, 5, 1.toShort()))).all().get()

        // When - 파티션을 5개에서 10개로 증가
        val newPartitions =
            mapOf(
                topicName to NewPartitions.increaseTo(10),
            )
        adminClient.createPartitions(newPartitions).all().get()

        // Then
        val topicDescription =
            adminClient
                .describeTopics(listOf(topicName))
                .allTopicNames()
                .get()[topicName]

        assertEquals(10, topicDescription!!.partitions().size)

        println("📈 파티션 증가 완료: 5 -> 10")
        println("⚠️ 주의: 파티션 감소는 불가능합니다!")
    }

    @Test
    fun `describeCluster - 클러스터 상태 확인`() {
        // When
        val clusterDescription = adminClient.describeCluster()
        val nodes = clusterDescription.nodes().get()
        val controller = clusterDescription.controller().get()
        val clusterId = clusterDescription.clusterId().get()

        // Then
        println("🖥️ Cluster Information:")
        println("   Cluster ID: $clusterId")
        println("   Controller: Broker ${controller.id()} (${controller.host()}:${controller.port()})")
        println("   Total Brokers: ${nodes.size}")
        nodes.forEach { node ->
            println("      - Broker ${node.id()}: ${node.host()}:${node.port()}")
        }

        assertTrue(nodes.isNotEmpty())
    }

    @Test
    fun `deleteTopics - 토픽 삭제`() {
        // Given
        val topicName = "deprecated-topic"
        adminClient.createTopics(listOf(NewTopic(topicName, 3, 1.toShort()))).all().get()

        // When
        adminClient.deleteTopics(listOf(topicName)).all().get()

        // Then
        Thread.sleep(1000) // 삭제 완료 대기
        val topics = adminClient.listTopics().names().get()
        assertTrue(!topics.contains(topicName))

        println("🗑️ Topic '$topicName' 삭제 완료")
        println("⚠️ 주의: 삭제는 되돌릴 수 없으며, 데이터도 함께 삭제됩니다!")
    }

    @Test
    fun `Consumer Lag 모니터링`() {
        // Given - 초기 메시지 생성 및 소비
        val topic = "lag-monitor-topic-v2"
        kafka.createTopic(topic, 3, 1)

        val producer = kafka.createProducer()

        // 1단계: 50개 메시지 발송 및 완전 소비
        repeat(50) { i ->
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

        val groupId = "lag-monitor-group-v2"
        val consumer = kafka.createConsumer(groupId = groupId)
        consumer.subscribe(listOf(topic))

        // 모두 소비
        repeat(5) {
            consumer.poll(Duration.ofMillis(500))
        }
        consumer.commitSync()
        consumer.close() // 컨슈머 종료

        println("✅ 첫 50개 메시지 소비 완료, 컨슈머 종료")
        Thread.sleep(1000)

        // 2단계: 추가로 50개 메시지 발송 (컨슈머 없으므로 lag 발생)
        repeat(50) { i ->
            producer.send(
                ProducerRecord(
                    topic,
                    i % 3,
                    "key-${i + 50}",
                    "value-${i + 50}",
                ),
            )
        }
        producer.flush()
        producer.close()

        println("✅ 추가 50개 메시지 발송 완료 (미소비 상태)")
        Thread.sleep(500)

        // When - Lag 계산
        val groupOffsets =
            adminClient
                .listConsumerGroupOffsets(groupId)
                .partitionsToOffsetAndMetadata()
                .get()

        val partitions = groupOffsets.keys
        val endOffsets =
            adminClient
                .listOffsets(
                    partitions.associateWith {
                        OffsetSpec.latest()
                    },
                ).all()
                .get()

        // Then
        println("\n📊 Consumer Lag Report:")
        var totalLag = 0L

        partitions.forEach { partition ->
            val currentOffset = groupOffsets[partition]?.offset() ?: 0L
            val endOffset = endOffsets[partition]?.offset() ?: 0L
            val lag = endOffset - currentOffset
            totalLag += lag

            println(
                "   ${partition.topic()}-${partition.partition()}: " +
                    "current=$currentOffset, end=$endOffset, lag=$lag",
            )
        }

        println("\n   Total Lag: $totalLag")
        println("   예상 Lag: ~50개 (추가 발송한 메시지)")

        // Lag 임계값 체크
        val LAG_THRESHOLD = 10L
        if (totalLag > LAG_THRESHOLD) {
            println("   ⚠️ WARNING: Lag exceeds threshold!")
            println("   💡 Consider:")
            println("      - Kafka Parallel Consumer 도입")
            println("      - Consumer 인스턴스 추가")
            println("      - 파티션 수 증가 (현재: 3개)")
        }

        assertTrue(totalLag > 40, "약 50개의 Lag이 발생해야 함 (실제: $totalLag)")
    }
}
