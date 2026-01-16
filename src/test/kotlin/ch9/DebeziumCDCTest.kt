package ch9

import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.StringDeserializer
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.MethodOrderer
import org.junit.jupiter.api.Order
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.TestMethodOrder
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.MySQLContainer
import org.testcontainers.containers.Network
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.utility.DockerImageName
import java.sql.Connection
import java.sql.DriverManager
import java.time.Duration
import java.util.Properties
import java.util.concurrent.TimeUnit

/**
 * Debezium MySQL Source Connector CDC 학습 테스트
 *
 * 학습 목표:
 * 1. Debezium Source Connector 설정 방법
 * 2. CDC 이벤트 구조 이해 (r, c, u, d operation)
 * 3. 스냅샷(Snapshot) 동작 이해
 * 4. 실시간 변경 캡처 (INSERT/UPDATE/DELETE)
 *
 * 아키텍처:
 * ┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
 * │  MySQL Shard 1  │───▶│    Debezium     │───▶│  Kafka Topics   │
 * │  MySQL Shard 2  │───▶│ Source Connector│───▶│  (CDC Events)   │
 * │  MySQL Shard 3  │───▶│                 │───▶│                 │
 * └─────────────────┘    └─────────────────┘    └─────────────────┘
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation::class)
class DebeziumCDCTest {

    private val network = Network.newNetwork()
    private val objectMapper = jacksonObjectMapper()
    private val httpClient = OkHttpClient.Builder()
        .connectTimeout(30, TimeUnit.SECONDS)
        .readTimeout(60, TimeUnit.SECONDS)
        .build()

    private lateinit var kafka: KafkaContainer
    private lateinit var kafkaConnect: GenericContainer<*>

    // CDC 대상 MySQL 컨테이너들
    private lateinit var mysql1: MySQLContainer<*> // id 1-1000
    private lateinit var mysql2: MySQLContainer<*> // id 1001-2000
    private lateinit var mysql3: MySQLContainer<*> // id 2001-3000

    private lateinit var connectRestUrl: String
    private lateinit var adminClient: AdminClient

    companion object {
        const val DATABASE_NAME = "cdc_db"
        const val TABLE_NAME = "users"
    }

    @BeforeAll
    fun setup() {
        println("========================================")
        println("Debezium CDC 학습 환경 구성")
        println("========================================")

        startKafka()
        startSourceMySQLs()
        startKafkaConnect()

        println("\n========================================")
        println("환경 구성 완료!")
        println("========================================")
    }

    private fun startKafka() {
        println("\n[1/3] Kafka 시작 중...")
        kafka = KafkaContainer("apache/kafka:3.7.0")
            .withNetwork(network)
            .withNetworkAliases("kafka")
            .withListener("kafka:19092")

        kafka.start()
        println("  ✓ Kafka 시작 완료: ${kafka.bootstrapServers}")

        adminClient = AdminClient.create(
            mapOf("bootstrap.servers" to kafka.bootstrapServers)
        )
    }

    private fun startSourceMySQLs() {
        println("\n[2/3] Source MySQL (Range Shards) 시작 중...")

        val mysqlImage = DockerImageName.parse("mysql:8.0")

        mysql1 = createMySQLContainer(mysqlImage, "source-shard1")
        mysql2 = createMySQLContainer(mysqlImage, "source-shard2")
        mysql3 = createMySQLContainer(mysqlImage, "source-shard3")

        listOf(mysql1, mysql2, mysql3).parallelStream().forEach { it.start() }

        println("  ✓ Source Shard 1 시작 완료 (Range: 1-1000)")
        println("  ✓ Source Shard 2 시작 완료 (Range: 1001-2000)")
        println("  ✓ Source Shard 3 시작 완료 (Range: 2001-3000)")

        initializeSourceData()
    }

    private fun createMySQLContainer(image: DockerImageName, networkAlias: String): MySQLContainer<*> {
        return MySQLContainer(image)
            .withNetwork(network)
            .withNetworkAliases(networkAlias)
            .withDatabaseName(DATABASE_NAME)
            .withUsername("debezium")
            .withPassword("dbz")
            // ========================================
            // Debezium CDC를 위한 MySQL binlog 설정
            // ========================================
            .withCommand(
                // server-id: MySQL 복제에서 각 서버를 구분하는 고유 ID (1~2^32-1)
                "--server-id=${networkAlias.hashCode().and(0xFFFF)}",
                // log-bin: binlog 파일명 prefix. binlog 활성화 필수
                "--log-bin=mysql-bin",
                // binlog-format: ROW 필수. 행 단위 변경사항 기록 (STATEMENT, MIXED는 CDC 불가)
                "--binlog-format=ROW",
                // binlog-row-image: FULL 권장. before/after 전체 컬럼 기록 (MINIMAL은 PK만)
                "--binlog-row-image=FULL",
                // gtid-mode: Global Transaction ID 활성화. 정확한 복제 위치 추적
                "--gtid-mode=ON",
                // enforce-gtid-consistency: GTID 모드에서 트랜잭션 일관성 강제
                "--enforce-gtid-consistency=ON"
            )
    }

    private fun grantReplicationPermission(container: MySQLContainer<*>) {
        val rootPw = container.password

        // Debezium이 필요한 모든 권한 부여
        // - REPLICATION SLAVE, REPLICATION CLIENT: binlog 읽기
        // - RELOAD: FLUSH 명령
        // - LOCK TABLES: 스냅샷 시 테이블 락
        // - SELECT: 데이터 읽기
        container.execInContainer(
            "mysql", "-uroot", "-p$rootPw",
            "-e", """
                GRANT REPLICATION SLAVE, REPLICATION CLIENT, RELOAD, LOCK TABLES ON *.* TO '${container.username}'@'%';
                GRANT SELECT ON *.* TO '${container.username}'@'%';
                FLUSH PRIVILEGES;
            """.trimIndent()
        )
    }

    private fun initializeSourceData() {
        println("\n  초기 데이터 삽입 중...")

        val shardData = listOf(
            Triple(mysql1, 1, 1000),
            Triple(mysql2, 1001, 2000),
            Triple(mysql3, 2001, 3000)
        )

        shardData.forEach { (container, startId, endId) ->
            // 컨테이너 내부에서 권한 부여
            grantReplicationPermission(container)

            getConnection(container).use { conn ->
                conn.createStatement().execute("""
                    CREATE TABLE IF NOT EXISTS $TABLE_NAME (
                        id BIGINT PRIMARY KEY,
                        name VARCHAR(100) NOT NULL,
                        email VARCHAR(200),
                        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
                    )
                """.trimIndent())

                // 초기 데이터 삽입 (샘플 5개)
                val sampleIds = listOf(startId, startId + 100, startId + 500, endId - 100, endId)
                    .filter { it in startId..endId }
                    .take(5)

                sampleIds.forEach { id ->
                    conn.createStatement().execute("""
                        INSERT INTO $TABLE_NAME (id, name, email)
                        VALUES ($id, 'User$id', 'user$id@example.com')
                    """.trimIndent())
                }
                println("    - Shard (${startId}-${endId}): ${sampleIds.size}건 삽입")
            }
        }
    }

    private fun startKafkaConnect() {
        println("\n[3/3] Kafka Connect (Debezium) 시작 중...")

        // ========================================
        // Kafka Connect 분산 모드 설정
        // ========================================
        kafkaConnect = GenericContainer(DockerImageName.parse("debezium/connect:2.5"))
            .withNetwork(network)
            .withNetworkAliases("kafka-connect")
            // REST API 포트 (Connector 생성/조회/삭제)
            .withExposedPorts(8083)
            // 연결할 Kafka 브로커 주소
            .withEnv("BOOTSTRAP_SERVERS", "kafka:19092")
            // Connect 클러스터의 Consumer Group ID (분산 모드에서 Worker 그룹핑)
            .withEnv("GROUP_ID", "connect-cluster")
            // Connector 설정 저장 토픽 (분산 모드에서 설정 공유)
            .withEnv("CONFIG_STORAGE_TOPIC", "connect-configs")
            // 처리된 offset 저장 토픽 (재시작 시 이어서 처리)
            .withEnv("OFFSET_STORAGE_TOPIC", "connect-offsets")
            // Connector/Task 상태 저장 토픽
            .withEnv("STATUS_STORAGE_TOPIC", "connect-status")
            // 메시지 Key 직렬화 형식 (Avro, Protobuf 등 선택 가능)
            .withEnv("KEY_CONVERTER", "org.apache.kafka.connect.json.JsonConverter")
            // 메시지 Value 직렬화 형식
            .withEnv("VALUE_CONVERTER", "org.apache.kafka.connect.json.JsonConverter")
            // REST API 헬스체크 (준비될 때까지 대기)
            .waitingFor(Wait.forHttp("/connectors").forPort(8083).forStatusCode(200))
            .withStartupTimeout(Duration.ofMinutes(3))

        kafkaConnect.start()
        connectRestUrl = "http://${kafkaConnect.host}:${kafkaConnect.getMappedPort(8083)}"
        println("  ✓ Kafka Connect 시작 완료: $connectRestUrl")

        val plugins = listConnectorPlugins()
        println("  사용 가능한 커넥터 플러그인:")
        plugins.forEach { println("    - $it") }
    }

    // ========================================
    // 테스트 케이스들
    // ========================================

    @Test
    @Order(1)
    fun `1_Debezium Source Connector 생성`() {
        println("\n========================================")
        println("Step 1: Debezium MySQL Source Connector 생성")
        println("========================================")

        val shards = listOf(
            Triple("source-connector-shard1", "source-shard1", "dbserver1"),
            Triple("source-connector-shard2", "source-shard2", "dbserver2"),
            Triple("source-connector-shard3", "source-shard3", "dbserver3")
        )

        shards.forEach { (connectorName, hostname, serverName) ->
            val config = createDebeziumSourceConfig(connectorName, hostname, serverName)
            val success = createConnector(connectorName, config)
            println("  ${if (success) "✓" else "✗"} $connectorName 생성 ${if (success) "완료" else "실패"}")
        }

        Thread.sleep(5000)

        println("\n  커넥터 상태 확인:")
        shards.forEach { (connectorName, _, _) ->
            val status = getConnectorStatus(connectorName)
            println("    - $connectorName: $status")
        }
    }

    @Test
    @Order(2)
    fun `2_초기 스냅샷 완료 확인`() {
        println("\n========================================")
        println("Step 2: 초기 스냅샷(Snapshot) 완료 확인")
        println("========================================")

        println("  스냅샷 진행 대기 중 (20초)...")
        Thread.sleep(20000)

        val topics = adminClient.listTopics().names().get()
        println("\n  생성된 CDC 토픽 목록:")
        topics.filter { it.contains("dbserver") }
            .sorted()
            .forEach { println("    - $it") }

        println("\n  토픽별 CDC 이벤트 수:")
        listOf("dbserver1", "dbserver2", "dbserver3").forEach { serverName ->
            val topicName = "$serverName.$DATABASE_NAME.$TABLE_NAME"
            if (topics.contains(topicName)) {
                val count = consumeAndCountMessages(topicName)
                println("    - $topicName: ${count}건")
            }
        }
    }

    @Test
    @Order(3)
    fun `3_CDC 이벤트 구조 확인`() {
        println("\n========================================")
        println("Step 3: CDC 이벤트 메시지 구조 확인")
        println("========================================")

        val topicName = "dbserver1.$DATABASE_NAME.$TABLE_NAME"
        val messages = consumeMessages(topicName, maxMessages = 1, timeout = Duration.ofSeconds(10))

        if (messages.isNotEmpty()) {
            val message = messages.first()
            println("\n  CDC 이벤트 예시:")
            println("  ─────────────────────────────────────")

            val json = objectMapper.readTree(message)
            val payload = json.get("payload")

            println("  Operation: ${payload?.get("op")?.asText()}")
            println("  Before: ${payload?.get("before")}")
            println("  After: ${payload?.get("after")}")
            println("  Source DB: ${payload?.get("source")?.get("db")?.asText()}")
            println("  Source Table: ${payload?.get("source")?.get("table")?.asText()}")
            println("  ─────────────────────────────────────")

            println("\n  Debezium Operation 코드 설명:")
            println("    - 'r' = READ (스냅샷에서 읽은 기존 데이터)")
            println("    - 'c' = CREATE (INSERT)")
            println("    - 'u' = UPDATE")
            println("    - 'd' = DELETE")
        }
    }

    @Test
    @Order(4)
    fun `4_실시간 CDC 테스트 - INSERT`() {
        println("\n========================================")
        println("Step 4: 실시간 CDC 테스트 - INSERT")
        println("========================================")

        val newId = 999L
        getConnection(mysql1).use { conn ->
            conn.createStatement().execute("""
                INSERT INTO $TABLE_NAME (id, name, email)
                VALUES ($newId, 'NewUser$newId', 'newuser$newId@example.com')
            """.trimIndent())
            println("  ✓ Source Shard 1에 새 레코드 삽입: id=$newId")
        }

        Thread.sleep(3000)

        val topicName = "dbserver1.$DATABASE_NAME.$TABLE_NAME"
        val messages = consumeMessages(topicName, maxMessages = 10, timeout = Duration.ofSeconds(5))

        val insertEvent = messages.mapNotNull { msg ->
            try {
                val json = objectMapper.readTree(msg)
                val payload = json.get("payload")
                if (payload?.get("op")?.asText() == "c" &&
                    payload.get("after")?.get("id")?.asLong() == newId) {
                    payload
                } else null
            } catch (e: Exception) { null }
        }.firstOrNull()

        if (insertEvent != null) {
            println("  ✓ CDC INSERT 이벤트 캡처 성공!")
            println("    - Operation: c (CREATE)")
            println("    - ID: ${insertEvent.get("after")?.get("id")}")
            println("    - Name: ${insertEvent.get("after")?.get("name")}")
            println("    - Before: ${insertEvent.get("before")} (INSERT이므로 null)")
        } else {
            println("  ⚠ CDC INSERT 이벤트를 찾지 못했습니다.")
        }
    }

    @Test
    @Order(5)
    fun `5_실시간 CDC 테스트 - UPDATE`() {
        println("\n========================================")
        println("Step 5: 실시간 CDC 테스트 - UPDATE")
        println("========================================")

        val updateId = 1L
        getConnection(mysql1).use { conn ->
            conn.createStatement().execute("""
                UPDATE $TABLE_NAME
                SET name = 'UpdatedUser$updateId', email = 'updated$updateId@example.com'
                WHERE id = $updateId
            """.trimIndent())
            println("  ✓ Source Shard 1 레코드 업데이트: id=$updateId")
        }

        Thread.sleep(3000)

        val topicName = "dbserver1.$DATABASE_NAME.$TABLE_NAME"
        val messages = consumeMessages(topicName, maxMessages = 20, timeout = Duration.ofSeconds(5))

        val updateEvent = messages.mapNotNull { msg ->
            try {
                val json = objectMapper.readTree(msg)
                val payload = json.get("payload")
                if (payload?.get("op")?.asText() == "u" &&
                    payload.get("after")?.get("id")?.asLong() == updateId) {
                    payload
                } else null
            } catch (e: Exception) { null }
        }.firstOrNull()

        if (updateEvent != null) {
            println("  ✓ CDC UPDATE 이벤트 캡처 성공!")
            println("    - Operation: u (UPDATE)")
            println("    - Before Name: ${updateEvent.get("before")?.get("name")}")
            println("    - After Name: ${updateEvent.get("after")?.get("name")}")
        } else {
            println("  ⚠ CDC UPDATE 이벤트를 찾지 못했습니다.")
        }
    }

    @Test
    @Order(6)
    fun `6_실시간 CDC 테스트 - DELETE`() {
        println("\n========================================")
        println("Step 6: 실시간 CDC 테스트 - DELETE")
        println("========================================")

        val deleteId = 999L
        getConnection(mysql1).use { conn ->
            conn.createStatement().execute("""
                DELETE FROM $TABLE_NAME WHERE id = $deleteId
            """.trimIndent())
            println("  ✓ Source Shard 1 레코드 삭제: id=$deleteId")
        }

        Thread.sleep(3000)

        val topicName = "dbserver1.$DATABASE_NAME.$TABLE_NAME"
        val messages = consumeMessages(topicName, maxMessages = 30, timeout = Duration.ofSeconds(5))

        val deleteEvent = messages.mapNotNull { msg ->
            try {
                val json = objectMapper.readTree(msg)
                val payload = json.get("payload")
                if (payload?.get("op")?.asText() == "d" &&
                    payload.get("before")?.get("id")?.asLong() == deleteId) {
                    payload
                } else null
            } catch (e: Exception) { null }
        }.firstOrNull()

        if (deleteEvent != null) {
            println("  ✓ CDC DELETE 이벤트 캡처 성공!")
            println("    - Operation: d (DELETE)")
            println("    - Deleted ID: ${deleteEvent.get("before")?.get("id")}")
            println("    - After: ${deleteEvent.get("after")} (DELETE이므로 null)")
        } else {
            println("  ⚠ CDC DELETE 이벤트를 찾지 못했습니다.")
        }
    }

    @Test
    @Order(7)
    fun `7_CDC 학습 요약`() {
        println("\n========================================")
        println("CDC 학습 요약")
        println("========================================")

        println("\n  [Source DB 현황]")
        var total = 0
        listOf(
            Triple(mysql1, "Shard 1", "1-1000"),
            Triple(mysql2, "Shard 2", "1001-2000"),
            Triple(mysql3, "Shard 3", "2001-3000")
        ).forEach { (container, name, range) ->
            val count = countRecords(container)
            total += count
            println("    - $name (Range $range): ${count}건")
        }
        println("    총: ${total}건")

        println("\n  [Connector 상태]")
        listConnectors().forEach { connectorName ->
            val status = getConnectorStatus(connectorName)
            println("    - $connectorName: $status")
        }

        println("\n  [CDC 토픽 현황]")
        val topics = adminClient.listTopics().names().get()
        listOf("dbserver1", "dbserver2", "dbserver3").forEach { serverName ->
            val topicName = "$serverName.$DATABASE_NAME.$TABLE_NAME"
            if (topics.contains(topicName)) {
                val count = consumeAndCountMessages(topicName)
                println("    - $topicName: ${count}건")
            }
        }

        println("\n  [핵심 학습 내용]")
        println("    1. Debezium은 MySQL binlog를 읽어 CDC 이벤트 생성")
        println("    2. snapshot.mode=initial: 초기 데이터 스냅샷 후 실시간 CDC")
        println("    3. CDC Operation: r(read), c(create), u(update), d(delete)")
        println("    4. 이벤트에는 before/after 상태가 포함됨")

        println("\n========================================")
        println("Debezium CDC 학습 완료!")
        println("========================================")
    }

    // ========================================
    // Helper 메서드들
    // ========================================

    /**
     * Debezium MySQL Source Connector 설정 생성
     *
     * 주요 설정 카테고리:
     * 1. 연결 설정: database.hostname, port, user, password
     * 2. 식별 설정: database.server.id, topic.prefix
     * 3. 필터 설정: database.include.list, table.include.list
     * 4. 스키마 히스토리: DDL 변경사항 추적
     * 5. 스냅샷 설정: 초기 데이터 로드 방식
     */
    private fun createDebeziumSourceConfig(
        connectorName: String,
        mysqlHostname: String,
        serverName: String
    ): Map<String, Any> {
        return mapOf(
            // ========================================
            // 기본 설정
            // ========================================
            // Debezium MySQL Connector 클래스
            "connector.class" to "io.debezium.connector.mysql.MySqlConnector",
            // 병렬 처리 Task 수 (MySQL은 binlog 특성상 1 권장)
            "tasks.max" to "1",

            // ========================================
            // MySQL 연결 설정
            // ========================================
            "database.hostname" to mysqlHostname,
            "database.port" to "3306",
            "database.user" to "debezium",
            "database.password" to "dbz",
            // MySQL 복제 슬레이브로 등록할 server-id (고유해야 함)
            "database.server.id" to mysqlHostname.hashCode().and(0xFFFF).toString(),

            // ========================================
            // 토픽 및 필터 설정
            // ========================================
            // CDC 토픽 prefix (토픽명: {prefix}.{db}.{table})
            "topic.prefix" to serverName,
            // CDC 대상 데이터베이스 (콤마로 여러 개 지정 가능)
            "database.include.list" to DATABASE_NAME,
            // CDC 대상 테이블 (정규식 지원, 콤마로 여러 개 지정 가능)
            "table.include.list" to "$DATABASE_NAME.$TABLE_NAME",

            // ========================================
            // 스키마 히스토리 설정
            // ========================================
            // DDL 변경사항을 저장할 Kafka 토픽 (binlog에는 DDL도 포함됨)
            "schema.history.internal.kafka.bootstrap.servers" to "kafka:19092",
            "schema.history.internal.kafka.topic" to "schema-changes.$serverName",

            // ========================================
            // 스냅샷 설정
            // ========================================
            // initial: 최초 시작 시 전체 데이터 스냅샷 후 실시간 CDC
            // schema_only: 스키마만 스냅샷, 데이터는 실시간 CDC부터
            // never: 스냅샷 없이 현재 binlog 위치부터 시작
            "snapshot.mode" to "initial",
            // 스키마 변경 이벤트 발행 여부
            "include.schema.changes" to "false"
        )
    }

    private fun createConnector(name: String, config: Map<String, Any>): Boolean {
        val body = objectMapper.writeValueAsString(
            mapOf("name" to name, "config" to config)
        )

        val request = Request.Builder()
            .url("$connectRestUrl/connectors")
            .post(body.toRequestBody("application/json".toMediaType()))
            .build()

        return try {
            httpClient.newCall(request).execute().use { response ->
                response.isSuccessful || response.code == 409
            }
        } catch (e: Exception) {
            println("  Error creating connector: ${e.message}")
            false
        }
    }

    private fun getConnectorStatus(name: String): String {
        val request = Request.Builder()
            .url("$connectRestUrl/connectors/$name/status")
            .get()
            .build()

        return try {
            httpClient.newCall(request).execute().use { response ->
                if (response.isSuccessful) {
                    val json = objectMapper.readTree(response.body?.string())
                    val state = json.get("connector")?.get("state")?.asText() ?: "UNKNOWN"
                    val task = json.get("tasks")?.firstOrNull()
                    val taskState = task?.get("state")?.asText() ?: "UNKNOWN"
                    val taskTrace = task?.get("trace")?.asText()?.take(200) ?: ""
                    if (taskTrace.isNotEmpty()) {
                        "connector=$state, task=$taskState, error=$taskTrace"
                    } else {
                        "connector=$state, task=$taskState"
                    }
                } else {
                    "NOT_FOUND"
                }
            }
        } catch (e: Exception) {
            "ERROR: ${e.message}"
        }
    }

    private fun listConnectors(): List<String> {
        val request = Request.Builder()
            .url("$connectRestUrl/connectors")
            .get()
            .build()

        return try {
            httpClient.newCall(request).execute().use { response ->
                if (response.isSuccessful) {
                    objectMapper.readTree(response.body?.string())
                        .map { it.asText() }
                } else {
                    emptyList()
                }
            }
        } catch (e: Exception) {
            emptyList()
        }
    }

    private fun listConnectorPlugins(): List<String> {
        val request = Request.Builder()
            .url("$connectRestUrl/connector-plugins")
            .get()
            .build()

        return try {
            httpClient.newCall(request).execute().use { response ->
                if (response.isSuccessful) {
                    objectMapper.readTree(response.body?.string())
                        .mapNotNull { it.get("class")?.asText() }
                        .filter { it.contains("Debezium", ignoreCase = true) ||
                                  it.contains("Mysql", ignoreCase = true) }
                } else {
                    emptyList()
                }
            }
        } catch (e: Exception) {
            emptyList()
        }
    }

    private fun getConnection(container: MySQLContainer<*>): Connection {
        return DriverManager.getConnection(
            container.jdbcUrl,
            container.username,
            container.password
        )
    }

    private fun countRecords(container: MySQLContainer<*>): Int {
        return getConnection(container).use { conn ->
            val rs = conn.createStatement().executeQuery("SELECT COUNT(*) FROM $TABLE_NAME")
            if (rs.next()) rs.getInt(1) else 0
        }
    }

    private fun consumeMessages(
        topic: String,
        maxMessages: Int,
        timeout: Duration
    ): List<String> {
        val consumer = createConsumer("test-consumer-${System.currentTimeMillis()}")
        consumer.subscribe(listOf(topic))

        val messages = mutableListOf<String>()
        val endTime = System.currentTimeMillis() + timeout.toMillis()

        while (messages.size < maxMessages && System.currentTimeMillis() < endTime) {
            val records = consumer.poll(Duration.ofMillis(500))
            records.forEach { record ->
                record.value()?.let { messages.add(it) }
            }
        }

        consumer.close()
        return messages
    }

    private fun consumeAndCountMessages(topic: String): Int {
        return consumeMessages(topic, maxMessages = 1000, timeout = Duration.ofSeconds(5)).size
    }

    private fun createConsumer(groupId: String): KafkaConsumer<String, String> {
        val props = Properties().apply {
            setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.bootstrapServers)
            setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
            setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
            setProperty(ConsumerConfig.GROUP_ID_CONFIG, groupId)
            setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
            setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false")
        }
        return KafkaConsumer(props)
    }

    @AfterAll
    fun tearDown() {
        println("\n환경 정리 중...")

        if (::adminClient.isInitialized) adminClient.close()
        if (::kafkaConnect.isInitialized) kafkaConnect.stop()
        if (::mysql1.isInitialized) mysql1.stop()
        if (::mysql2.isInitialized) mysql2.stop()
        if (::mysql3.isInitialized) mysql3.stop()
        if (::kafka.isInitialized) kafka.stop()
        network.close()

        println("환경 정리 완료!")
    }
}
