package ch5

import KafkaBootStrap
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.NewPartitionReassignment
import org.apache.kafka.clients.admin.OffsetSpec
import org.apache.kafka.clients.admin.RecordsToDelete
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.ElectionType
import org.apache.kafka.common.TopicPartition
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import java.util.Optional
import kotlin.test.assertTrue

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class AdminClientAdvancedTest {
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
    fun `토픽 레코드 삭제 - 특정 오프셋 이전 데이터 삭제`() {
        // Given - 메시지 생성
        val topic = "record-deletion-topic"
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

        Thread.sleep(1000)

        // Before - 삭제 전 각 파티션의 earliest/latest 오프셋 확인
        val partitions = (0..2).map { TopicPartition(topic, it) }.toSet()

        val earliestBefore =
            adminClient
                .listOffsets(
                    partitions.associateWith { OffsetSpec.earliest() },
                ).all()
                .get()

        val latestBefore =
            adminClient
                .listOffsets(
                    partitions.associateWith { OffsetSpec.latest() },
                ).all()
                .get()

        println("📊 삭제 전 상태:")
        partitions.forEach { partition ->
            val earliest = earliestBefore[partition]?.offset() ?: 0L
            val latest = latestBefore[partition]?.offset() ?: 0L
            println("   Partition ${partition.partition()}: earliest=$earliest, latest=$latest (총 ${latest - earliest}개)")
        }

        // When - 각 파티션에서 오프셋 20 이전의 레코드 삭제
        val recordsToDelete =
            partitions.associateWith {
                RecordsToDelete.beforeOffset(20L)
            }

        val result = adminClient.deleteRecords(recordsToDelete)
        result.all().get()

        // Then - 삭제 후 확인
        Thread.sleep(1000) // 삭제 완료 대기

        val earliestAfter =
            adminClient
                .listOffsets(
                    partitions.associateWith { OffsetSpec.earliest() },
                ).all()
                .get()

        val latestAfter =
            adminClient
                .listOffsets(
                    partitions.associateWith { OffsetSpec.latest() },
                ).all()
                .get()

        println("\n✅ 삭제 후 상태:")
        partitions.forEach { partition ->
            val earliest = earliestAfter[partition]?.offset() ?: 0L
            val latest = latestAfter[partition]?.offset() ?: 0L
            val deleted = earliest - (earliestBefore[partition]?.offset() ?: 0L)

            println("   Partition ${partition.partition()}: earliest=$earliest, latest=$latest (삭제: ${deleted}개)")

            // 검증: earliest가 20 이상이어야 함
            assertTrue(earliest >= 20L, "Partition ${partition.partition()}의 earliest가 20 이상이어야 함")
        }

        println("\n💡 활용 사례:")
        println("   - 개인정보 보유기간 만료 데이터 삭제")
        println("   - retention 설정 전에 수동 삭제")
        println("   - 테스트 데이터 정리")
        println("   ⚠️ 주의: 삭제된 레코드는 복구 불가능!")
    }

    @Test
    fun `deleteRecords - 특정 기간 레코드 삭제`() {
        // Given
        val topic = "user-activity-topic"
        kafka.createTopic(topic, 3, 1)

        val producer = kafka.createProducer()

        // 30일 전 데이터 (삭제 대상)
        val thirtyDaysAgo = System.currentTimeMillis() - (30L * 24 * 60 * 60 * 1000)
        repeat(50) { i ->
            producer.send(
                ProducerRecord(
                    topic,
                    i % 3,
                    thirtyDaysAgo + i * 1000,
                    "old-user-$i",
                    "old-activity-$i",
                ),
            )
        }

        Thread.sleep(100)

        // 최근 데이터 (유지)
        val now = System.currentTimeMillis()
        repeat(50) { i ->
            producer.send(
                ProducerRecord(
                    topic,
                    i % 3,
                    now + i * 1000,
                    "new-user-$i",
                    "new-activity-$i",
                ),
            )
        }
        producer.flush()
        producer.close()

        Thread.sleep(1000)

        // When - 7일 전 이전의 모든 레코드 찾아서 삭제
        val sevenDaysAgo = System.currentTimeMillis() - (7L * 24 * 60 * 60 * 1000)
        val partitions = (0..2).map { TopicPartition(topic, it) }.toSet()

        // 1. 7일 전 시점의 오프셋 찾기
        val offsetsForTimestamp =
            adminClient
                .listOffsets(
                    partitions.associateWith { OffsetSpec.forTimestamp(sevenDaysAgo) },
                ).all()
                .get()

        println("📅 7일 전 시점의 오프셋:")
        val recordsToDelete = mutableMapOf<TopicPartition, RecordsToDelete>()

        offsetsForTimestamp.forEach { (partition, listOffsetResult) ->
            val offset = listOffsetResult.offset()
            println("   Partition ${partition.partition()}: offset=$offset")

            if (offset > 0) {
                recordsToDelete[partition] = RecordsToDelete.beforeOffset(offset)
            }
        }

        // 2. 해당 오프셋 이전 레코드 삭제
        if (recordsToDelete.isNotEmpty()) {
            val result = adminClient.deleteRecords(recordsToDelete)
            result.all().get()

            println("\n✅ 7일 이상 된 데이터 삭제")
        }

        println("\n💡 실무 적용:")
        println("   - 스케줄러로 매일 실행 (예: 새벽 2시)")
        println("   - 삭제 전 백업 또는 아카이빙")
        println("   - 감사 로그 기록")
    }

    @Test
    fun `리더 선출 - Preferred Leader Election`() {
        // Given - 복제본이 여러 개인 토픽 생성
        val topic = "leader-election-topic"
        kafka.createTopic(topic, 3, 1) // 단일 브로커 환경이므로 replication=1

        val producer = kafka.createProducer()
        repeat(10) { i ->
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

        // Before - 현재 리더 확인
        val topicDescription =
            adminClient
                .describeTopics(listOf(topic))
                .allTopicNames()
                .get()[topic]

        println("📊 리더 선출 전:")
        topicDescription?.partitions()?.forEach { partition ->
            val leader = partition.leader()
            val replicas = partition.replicas()
            val isr = partition.isr() // in sync replicas

            println("   Partition ${partition.partition()}:")
            println("      Leader: Broker ${leader?.id()} (${leader?.host()})")
            println("      Replicas: ${replicas.map { it.id() }}")
            println("      ISR: ${isr.map { it.id() }}")
        }

        // When - Preferred Leader Election 실행
        val partitions = (0..2).map { TopicPartition(topic, it) }.toSet()

        val result =
            adminClient.electLeaders(
                ElectionType.PREFERRED, // Preferred 리더 선출
                partitions,
            )

        try {
            result.all().get()
            println("\n✅ Preferred Leader Election 성공")
        } catch (e: Exception) {
            println("\n⚠️ 단일 브로커 환경에서는 리더 변경이 발생하지 않을 수 있음")
            println("   실제 다중 브로커 환경에서는 리더가 preferred replica로 재할당됨")
        }

        // Then - 리더 재확인
        val topicDescriptionAfter =
            adminClient
                .describeTopics(listOf(topic))
                .allTopicNames()
                .get()[topic]

        println("\n📊 리더 선출 후:")
        topicDescriptionAfter?.partitions()?.forEach { partition ->
            val leader = partition.leader()
            println("   Partition ${partition.partition()}: Leader = Broker ${leader?.id()}")
        }

        println("\n💡 활용 사례:")
        println("   - 브로커 재시작 후 리더 재분배")
        println("   - 부하 분산 (리더가 특정 브로커에 몰렸을 때)")
        println("   - 계획된 유지보수 전 리더 이동")
    }

    @Test
    fun `리더 선출 - Unclean Leader Election (비상 상황)`() {
        // Given
        val topic = "unclean-election-topic"
        kafka.createTopic(topic, 3, 1)

        // When - Unclean Leader Election (ISR 밖의 복제본도 리더 가능)
        val partitions = setOf(TopicPartition(topic, 0))

        val result =
            adminClient.electLeaders(
                ElectionType.UNCLEAN, // ISR 밖 복제본도 리더 가능
                partitions,
            )

        try {
            result.all().get()
            println("✅ Unclean Leader Election 완료")
        } catch (e: Exception) {
            println("⚠️ Unclean election은 비상 상황에서만 사용")
            println("   현재 환경: ${e.message}")
        }

        println("\n💡 Unclean vs Preferred:")
        println("   Preferred: ISR 내에서만 리더 선출 (안전)")
        println("   Unclean: ISR 밖 복제본도 가능 (데이터 손실 위험)")
        println("   ⚠️ Unclean은 모든 ISR이 다운된 극단적 상황에서만 사용!")
    }

    @Test
    fun `레플리카 재할당 - 파티션을 다른 브로커로 이동`() {
        // Given
        val topic = "reassignment-topic"
        kafka.createTopic(topic, 3, 1)

        val producer = kafka.createProducer()
        repeat(100) { i ->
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

        // Before - 현재 레플리카 배치 확인
        val topicDescription =
            adminClient
                .describeTopics(listOf(topic))
                .allTopicNames()
                .get()[topic]

        println("📊 재할당 전 레플리카 배치:")
        topicDescription?.partitions()?.forEach { partition ->
            val replicas = partition.replicas().map { it.id() }
            println("   Partition ${partition.partition()}: Replicas $replicas")
        }

        // When - 레플리카 재할당
        // 단일 브로커 환경이므로 실제 이동은 발생하지 않지만, API 사용법 시연
        val reassignments =
            mapOf(
                TopicPartition(topic, 0) to
                    Optional.of(
                        NewPartitionReassignment(listOf(0)), // Broker 0으로 할당
                    ),
                TopicPartition(topic, 1) to
                    Optional.of(
                        NewPartitionReassignment(listOf(0)),
                    ),
                TopicPartition(topic, 2) to
                    Optional.of(
                        NewPartitionReassignment(listOf(0)),
                    ),
            )

        try {
            val result = adminClient.alterPartitionReassignments(reassignments)
            result.all().get()

            println("\n✅ 레플리카 재할당 요청 완료")

            // 재할당 진행 상황 확인
            Thread.sleep(2000)

            val reassignmentStatus =
                adminClient
                    .listPartitionReassignments()
                    .reassignments()
                    .get()

            if (reassignmentStatus.isEmpty()) {
                println("   재할당이 완료되었거나 필요하지 않음")
            } else {
                println("   재할당 진행 중:")
                reassignmentStatus.forEach { (partition, reassignment) ->
                    println("      Partition ${partition.partition()}: ${reassignment.replicas()}")
                }
            }
        } catch (e: Exception) {
            println("\n⚠️ 단일 브로커 환경에서는 재할당이 제한적")
            println("   실제 다중 브로커 환경에서 사용: ${e.message}")
        }

        // Then - 재할당 후 레플리카 확인
        val topicDescriptionAfter =
            adminClient
                .describeTopics(listOf(topic))
                .allTopicNames()
                .get()[topic]

        println("\n📊 재할당 후 레플리카 배치:")
        topicDescriptionAfter?.partitions()?.forEach { partition ->
            val replicas = partition.replicas().map { it.id() }
            println("   Partition ${partition.partition()}: Replicas $replicas")
        }

        println("\n💡 활용 사례:")
        println("   - 신규 브로커 추가 후 파티션 분산")
        println("   - 브로커 제거 전 파티션 이동")
        println("   - 디스크 불균형 해소")
        println("   - 특정 브로커 부하 분산")
    }

    @Test
    fun `레플리카 재할당 - 진행 상황 모니터링`() {
        // Given
        val topic = "monitor-reassignment-topic"
        kafka.createTopic(topic, 5, 1)

        // When - 현재 진행 중인 재할당 확인
        val reassignments =
            adminClient
                .listPartitionReassignments()
                .reassignments()
                .get()

        // Then
        if (reassignments.isEmpty()) {
            println("📊 진행 중인 레플리카 재할당 없음")
        } else {
            println("📊 진행 중인 레플리카 재할당:")
            reassignments.forEach { (partition, reassignment) ->
                println("   ${partition.topic()}-${partition.partition()}:")
                println("      Replicas: ${reassignment.replicas()}")
                println("      Adding: ${reassignment.addingReplicas()}")
                println("      Removing: ${reassignment.removingReplicas()}")
            }
        }

        println("\n💡 실무 활용:")
        println("   - 대규모 재할당 시 진행률 모니터링")
        println("   - 재할당 완료 대기")
        println("   - 이상 상황 감지 (오래 걸리는 재할당)")
    }

    @Test
    fun `alterPartitionReassignments - 진행 중인 재할당 취소`() {
        // Given - 재할당 시작
        val topic = "cancel-reassignment-topic"
        kafka.createTopic(topic, 3, 1)

        val partitions = (0..2).map { TopicPartition(topic, it) }

        // When - 재할당 취소 (Optional.empty()로 설정)
        val cancellations =
            partitions.associateWith {
                Optional.empty<NewPartitionReassignment>()
            }

        try {
            val result = adminClient.alterPartitionReassignments(cancellations)
            result.all().get()

            println("✅ 레플리카 재할당 취소 요청 완료")
        } catch (e: Exception) {
            println("⚠️ 취소할 재할당이 없음: ${e.message}")
        }

        println("\n💡 활용:")
        println("   - 잘못된 재할당 설정 발견 시 취소")
        println("   - 시스템 부하가 높을 때 재할당 중단")
        println("   - 계획된 유지보수 변경")
    }

    @Test
    fun `계획된 브로커 재시작 전 리더 이동`() {
        // Given - 운영 중인 토픽
        val topic = "production-topic"
        kafka.createTopic(topic, 10, 1)

        println("🔧 시나리오: Broker 0 재시작 예정")
        println("   목표: 데이터 손실 없이 안전하게 재시작")

        // Step 1: 현재 Broker 0이 리더인 파티션 확인
        val topicDescription =
            adminClient
                .describeTopics(listOf(topic))
                .allTopicNames()
                .get()[topic]

        val broker0LeaderPartitions = mutableListOf<TopicPartition>()
        topicDescription?.partitions()?.forEach { partition ->
            if (partition.leader()?.id() == 0) {
                broker0LeaderPartitions.add(TopicPartition(topic, partition.partition()))
            }
        }

        println("\n📊 Step 1: Broker 0이 리더인 파티션 확인")
        println("   총 ${broker0LeaderPartitions.size}개 파티션")

        // Step 2: Preferred Leader Election으로 리더 이동 시도
        if (broker0LeaderPartitions.isNotEmpty()) {
            println("\n🔄 Step 2: 리더를 다른 브로커로 이동")

            try {
                val result =
                    adminClient.electLeaders(
                        ElectionType.PREFERRED,
                        broker0LeaderPartitions.toSet(),
                    )
                result.all().get()
                println("   ✅ 리더 이동 완료")
            } catch (e: Exception) {
                println("   ⚠️ 단일 브로커 환경에서는 리더 이동 불가")
            }
        }

        // Step 3: ISR 상태 확인
        println("\n🔍 Step 3: ISR 동기화 확인")
        val topicDescriptionAfter =
            adminClient
                .describeTopics(listOf(topic))
                .allTopicNames()
                .get()[topic]

        topicDescriptionAfter?.partitions()?.forEach { partition ->
            val replicas = partition.replicas().size
            val isr = partition.isr().size
            val inSync = replicas == isr

            println(
                "   Partition ${partition.partition()}: " +
                    "Replicas=$replicas, ISR=$isr ${if (inSync) "✅" else "⚠️"}",
            )
        }

        println("\n✅ Step 4: 안전하게 Broker 0 재시작 가능")
        println("   - 모든 리더가 다른 브로커로 이동")
        println("   - 모든 파티션의 복제본이 동기화됨")
        println("   - 데이터 손실 위험 최소화")
    }
}
