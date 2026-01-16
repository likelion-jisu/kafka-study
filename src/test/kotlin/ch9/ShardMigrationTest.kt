package ch9

import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.streams.KafkaStreams
import org.apache.kafka.streams.StreamsBuilder
import org.apache.kafka.streams.StreamsConfig
import org.apache.kafka.streams.kstream.Consumed
import org.apache.kafka.streams.kstream.Produced
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.MethodOrderer
import org.junit.jupiter.api.Order
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.TestMethodOrder
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.MySQLContainer
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.containers.Network
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.utility.DockerImageName
import java.sql.Connection
import java.sql.DriverManager
import java.time.Duration
import java.util.Properties
import java.util.concurrent.TimeUnit

/**
 * Kafka Streams 기반 Modular Shard 라우팅 테스트
 *
 * 아키텍처:
 * ┌─────────────┐    ┌─────────────┐    ┌─────────────────┐    ┌─────────────┐    ┌───────────┐
 * │  Source DB  │───▶│  Debezium   │───▶│  Kafka Streams  │───▶│  JDBC Sink  │───▶│ Target DB │
 * │ (Range Shard)    │  CDC Topic  │    │  (id%3 Router)  │    │  Connector  │    │(Mod Shard)│
 * └─────────────┘    └─────────────┘    └─────────────────┘    └─────────────┘    └───────────┘
 *
 * 장점:
 * 1. Stateless 변환으로 성능 우수
 * 2. Kafka의 내결함성/확장성 활용
 * 3. 라우팅 로직과 Sink 로직 완전 분리
 * 4. JDBC Sink Connector의 자동 오프셋 관리 활용
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation::class)
class ShardMigrationTest {

    private val network = Network.newNetwork()
    private val objectMapper = jacksonObjectMapper()
    private val httpClient = OkHttpClient.Builder()
        .connectTimeout(30, TimeUnit.SECONDS)
        .readTimeout(60, TimeUnit.SECONDS)
        .build()

    private lateinit var kafka: KafkaContainer
    private lateinit var kafkaConnect: GenericContainer<*>
    private lateinit var adminClient: AdminClient

    // Source MySQL (Range Shards)
    private lateinit var sourceShard1: MySQLContainer<*>
    private lateinit var sourceShard2: MySQLContainer<*>
    private lateinit var sourceShard3: MySQLContainer<*>

    // Target MySQL (Modular Shards)
    private lateinit var targetMod0: MySQLContainer<*>
    private lateinit var targetMod1: MySQLContainer<*>
    private lateinit var targetMod2: MySQLContainer<*>

    private lateinit var connectRestUrl: String
    private var streamsApp: KafkaStreams? = null

    companion object {
        const val DATABASE_NAME = "migration_db"
        const val TABLE_NAME = "users"

        // Debezium CDC 토픽 (입력)
        val SOURCE_TOPICS = listOf(
            "shard1.$DATABASE_NAME.$TABLE_NAME",
            "shard2.$DATABASE_NAME.$TABLE_NAME",
            "shard3.$DATABASE_NAME.$TABLE_NAME"
        )

        // Modular 라우팅 토픽 (출력)
        const val ROUTED_TOPIC_MOD0 = "routed.users.mod0"
        const val ROUTED_TOPIC_MOD1 = "routed.users.mod1"
        const val ROUTED_TOPIC_MOD2 = "routed.users.mod2"
    }

    @BeforeAll
    fun setup() {
        println("========================================")
        println("Kafka Streams 라우팅 테스트 환경 구성")
        println("========================================")

        startKafka()
        startSourceMySQLs()
        startTargetMySQLs()
        startKafkaConnect()
        createRoutingTopics()

        println("\n✓ 환경 구성 완료!")
    }

    private fun startKafka() {
        println("\n[Kafka] 시작 중...")
        kafka = KafkaContainer("apache/kafka:3.7.0")
            .withNetwork(network)
            .withNetworkAliases("kafka")
            .withListener("kafka:19092")  // 내부 네트워크용 리스너
        kafka.start()

        adminClient = AdminClient.create(
            mapOf("bootstrap.servers" to kafka.bootstrapServers)
        )
        println("  → ${kafka.bootstrapServers}")
    }

    private fun createRoutingTopics() {
        println("\n[라우팅 토픽 생성]")
        val topics = listOf(ROUTED_TOPIC_MOD0, ROUTED_TOPIC_MOD1, ROUTED_TOPIC_MOD2)
            .map { NewTopic(it, 3, 1.toShort()) }

        adminClient.createTopics(topics).all().get()
        topics.forEach { println("  ✓ ${it.name()} 생성") }
    }

    private fun startSourceMySQLs() {
        println("\n[Source MySQL] 시작 중...")
        val mysqlImage = DockerImageName.parse("mysql:8.0")

        sourceShard1 = createSourceMySQL(mysqlImage, "source-shard1")
        sourceShard2 = createSourceMySQL(mysqlImage, "source-shard2")
        sourceShard3 = createSourceMySQL(mysqlImage, "source-shard3")

        listOf(sourceShard1, sourceShard2, sourceShard3).parallelStream().forEach { it.start() }

        // 초기 데이터 설정
        setupSourceData(sourceShard1, 1, 30)
        setupSourceData(sourceShard2, 31, 60)
        setupSourceData(sourceShard3, 61, 90)

        println("  → Shard1: 1-30, Shard2: 31-60, Shard3: 61-90")
    }

    private fun createSourceMySQL(image: DockerImageName, alias: String): MySQLContainer<*> {
        return MySQLContainer(image)
            .withNetwork(network)
            .withNetworkAliases(alias)
            .withDatabaseName(DATABASE_NAME)
            .withUsername("debezium")
            .withPassword("dbz")
            .withCommand(
                "--server-id=${alias.hashCode().and(0xFFFF)}",
                "--log-bin=mysql-bin",
                "--binlog-format=ROW",
                "--binlog-row-image=FULL",
                "--gtid-mode=ON",
                "--enforce-gtid-consistency=ON"
            )
    }

    private fun grantReplicationPermission(container: MySQLContainer<*>) {
        val rootPw = container.password
        container.execInContainer(
            "mysql", "-uroot", "-p$rootPw",
            "-e", """
                GRANT REPLICATION SLAVE, REPLICATION CLIENT, RELOAD, LOCK TABLES ON *.* TO 'debezium'@'%';
                GRANT SELECT ON *.* TO 'debezium'@'%';
                FLUSH PRIVILEGES;
            """.trimIndent()
        )
    }

    private fun setupSourceData(container: MySQLContainer<*>, startId: Int, endId: Int) {
        grantReplicationPermission(container)

        getConnection(container).use { conn ->
            conn.createStatement().execute("""
                CREATE TABLE IF NOT EXISTS $TABLE_NAME (
                    id BIGINT PRIMARY KEY,
                    name VARCHAR(100) NOT NULL,
                    email VARCHAR(200),
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """.trimIndent())

            // 연속 데이터 삽입
            (startId..endId).forEach { id ->
                conn.createStatement().execute("""
                    INSERT INTO $TABLE_NAME (id, name, email)
                    VALUES ($id, 'User$id', 'user$id@example.com')
                """.trimIndent())
            }
        }
    }

    private fun startTargetMySQLs() {
        println("\n[Target MySQL] 시작 중...")
        val mysqlImage = DockerImageName.parse("mysql:8.0")

        targetMod0 = createTargetMySQL(mysqlImage, "target-mod0")
        targetMod1 = createTargetMySQL(mysqlImage, "target-mod1")
        targetMod2 = createTargetMySQL(mysqlImage, "target-mod2")

        listOf(targetMod0, targetMod1, targetMod2).parallelStream().forEach { it.start() }

        // Target 테이블 생성
        listOf(targetMod0, targetMod1, targetMod2).forEach { container ->
            getConnection(container).use { conn ->
                conn.createStatement().execute("""
                    CREATE TABLE IF NOT EXISTS $TABLE_NAME (
                        id BIGINT PRIMARY KEY,
                        name VARCHAR(100),
                        email VARCHAR(200),
                        __deleted VARCHAR(10) DEFAULT 'false'
                    )
                """.trimIndent())
            }
        }

        println("  → Mod0 (id%3=0), Mod1 (id%3=1), Mod2 (id%3=2)")
    }

    private fun createTargetMySQL(image: DockerImageName, alias: String): MySQLContainer<*> {
        return MySQLContainer(image)
            .withNetwork(network)
            .withNetworkAliases(alias)
            .withDatabaseName(DATABASE_NAME)
            .withUsername("sink")
            .withPassword("sink")
    }

    private fun startKafkaConnect() {
        println("\n[Kafka Connect] 시작 중...")

        kafkaConnect = GenericContainer(DockerImageName.parse("debezium/connect:2.5"))
            .withNetwork(network)
            .withNetworkAliases("kafka-connect")
            .withExposedPorts(8083)
            .withEnv("BOOTSTRAP_SERVERS", "kafka:19092")
            .withEnv("GROUP_ID", "connect-cluster")
            .withEnv("CONFIG_STORAGE_TOPIC", "connect-configs")
            .withEnv("OFFSET_STORAGE_TOPIC", "connect-offsets")
            .withEnv("STATUS_STORAGE_TOPIC", "connect-status")
            .withEnv("KEY_CONVERTER", "org.apache.kafka.connect.json.JsonConverter")
            .withEnv("VALUE_CONVERTER", "org.apache.kafka.connect.json.JsonConverter")
            .waitingFor(Wait.forHttp("/connectors").forPort(8083).forStatusCode(200))
            .withStartupTimeout(Duration.ofMinutes(3))

        kafkaConnect.start()
        connectRestUrl = "http://${kafkaConnect.host}:${kafkaConnect.getMappedPort(8083)}"
        println("  → $connectRestUrl")
    }

    // ========================================
    // 테스트 케이스
    // ========================================

    @Test
    @Order(1)
    fun `1_Debezium Source Connector 생성`() {
        println("\n========================================")
        println("Step 1: Debezium MySQL Source Connector 생성")
        println("========================================")

        val connectors = listOf(
            Triple("dbz-shard1", "source-shard1", "shard1"),
            Triple("dbz-shard2", "source-shard2", "shard2"),
            Triple("dbz-shard3", "source-shard3", "shard3")
        )

        connectors.forEach { (name, host, prefix) ->
            createDebeziumConnector(name, host, prefix)
            println("  ✓ $name 생성 완료")
        }

        Thread.sleep(5000)
        connectors.forEach { (name, _, _) ->
            println("  상태: $name → ${getConnectorStatus(name)}")
        }
    }

    @Test
    @Order(2)
    fun `2_Kafka Streams 라우터 시작`() {
        println("\n========================================")
        println("Step 2: Kafka Streams Modular 라우터 시작")
        println("========================================")

        val streamsConfig = Properties().apply {
            put(StreamsConfig.APPLICATION_ID_CONFIG, "modular-shard-router")
            put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.bootstrapServers)
            put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String()::class.java)
            put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String()::class.java)
            // 빠른 처리를 위한 설정
            put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 100)
            put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0)
        }

        val builder = StreamsBuilder()

        // 모든 Source 토픽을 하나의 스트림으로 병합
        val sourceStream = builder.stream(
            SOURCE_TOPICS,
            Consumed.with(Serdes.String(), Serdes.String())
        )

        // id % 3 기반으로 분기
        val transformedStream = sourceStream
            .peek { _, value ->
                val id = extractId(value)
                if (id != null) {
                    println("  [Streams] 라우팅: id=$id → mod${id % 3}")
                }
            }
            .mapValues { value ->
                // Debezium 이벤트에서 after 필드 추출 (ExtractNewRecordState 대체)
                transformDebeziumEvent(value)
            }
            .filter { _, value -> value != null }
            .selectKey { _, value ->
                // id를 키로 설정 (JDBC Sink의 pk.mode=record_key 용)
                extractIdFromTransformed(value)
            }

        // Mod 0으로 라우팅
        transformedStream
            .filter { _, value -> extractModValue(value) == 0 }
            .to(ROUTED_TOPIC_MOD0, Produced.with(Serdes.String(), Serdes.String()))

        // Mod 1으로 라우팅
        transformedStream
            .filter { _, value -> extractModValue(value) == 1 }
            .to(ROUTED_TOPIC_MOD1, Produced.with(Serdes.String(), Serdes.String()))

        // Mod 2로 라우팅
        transformedStream
            .filter { _, value -> extractModValue(value) == 2 }
            .to(ROUTED_TOPIC_MOD2, Produced.with(Serdes.String(), Serdes.String()))

        val topology = builder.build()
        streamsApp = KafkaStreams(topology, streamsConfig)

        streamsApp!!.start()
        println("  ✓ Kafka Streams 라우터 시작됨")

        // 토폴로지 출력
        println("\n  Streams 토폴로지:")
        println("  ─────────────────────────────────────")
        topology.describe().toString().lines().take(15).forEach {
            println("  $it")
        }
    }

    @Test
    @Order(3)
    fun `3_스냅샷 및 라우팅 대기`() {
        println("\n========================================")
        println("Step 3: 스냅샷 및 라우팅 처리 대기")
        println("========================================")

        println("  CDC 이벤트 처리 대기 중 (15초)...")
        Thread.sleep(15000)

        // 라우팅된 토픽 메시지 수 확인
        println("\n  라우팅된 토픽별 메시지 수:")
        listOf(ROUTED_TOPIC_MOD0, ROUTED_TOPIC_MOD1, ROUTED_TOPIC_MOD2).forEach { topic ->
            val count = countMessagesInTopic(topic)
            println("    - $topic: ${count}건")
        }
    }

    @Test
    @Order(4)
    fun `4_JDBC Sink Connector 생성`() {
        println("\n========================================")
        println("Step 4: JDBC Sink Connector 생성")
        println("========================================")

        val sinkConfigs = listOf(
            Triple("jdbc-sink-mod0", "target-mod0", ROUTED_TOPIC_MOD0),
            Triple("jdbc-sink-mod1", "target-mod1", ROUTED_TOPIC_MOD1),
            Triple("jdbc-sink-mod2", "target-mod2", ROUTED_TOPIC_MOD2)
        )

        sinkConfigs.forEach { (name, targetHost, topic) ->
            val success = createJdbcSinkConnector(name, targetHost, topic)
            println("  ${if (success) "✓" else "✗"} $name 생성 ${if (success) "완료" else "실패"}")
        }

        Thread.sleep(5000)
        sinkConfigs.forEach { (name, _, _) ->
            println("  상태: $name → ${getConnectorStatus(name)}")
        }
    }

    @Test
    @Order(5)
    fun `5_Target DB 데이터 검증`() {
        println("\n========================================")
        println("Step 5: Target DB 데이터 검증")
        println("========================================")

        // Sink 처리 대기
        Thread.sleep(10000)

        val results = listOf(
            Triple(targetMod0, "Mod 0", 0),
            Triple(targetMod1, "Mod 1", 1),
            Triple(targetMod2, "Mod 2", 2)
        )

        var allValid = true

        results.forEach { (container, label, expectedMod) ->
            getConnection(container).use { conn ->
                val rs = conn.createStatement().executeQuery(
                    "SELECT id, name FROM $TABLE_NAME WHERE __deleted = 'false' ORDER BY id"
                )

                println("\n  [$label] id % 3 == $expectedMod:")
                val records = mutableListOf<Long>()
                var invalidCount = 0

                while (rs.next()) {
                    val id = rs.getLong("id")
                    records.add(id)
                    if ((id % 3).toInt() != expectedMod) {
                        invalidCount++
                        allValid = false
                    }
                }

                if (records.isEmpty()) {
                    println("    (데이터 없음)")
                } else {
                    val preview = records.take(10).joinToString(", ")
                    val suffix = if (records.size > 10) " ... (외 ${records.size - 10}건)" else ""
                    println("    IDs: $preview$suffix")
                    println("    총: ${records.size}건, 검증: ${if (invalidCount == 0) "PASS ✓" else "FAIL ✗ (${invalidCount}건 오류)"}")
                }
            }
        }

        println("\n  전체 검증 결과: ${if (allValid) "PASS ✓" else "FAIL ✗"}")
    }

    @Test
    @Order(6)
    fun `6_실시간 CDC 테스트`() {
        println("\n========================================")
        println("Step 6: 실시간 CDC 테스트")
        println("========================================")

        // 새 데이터 삽입
        val newId = 9999L
        val expectedMod = (newId % 3).toInt()

        getConnection(sourceShard1).use { conn ->
            conn.createStatement().execute("""
                INSERT INTO $TABLE_NAME (id, name, email)
                VALUES ($newId, 'StreamsTestUser', 'streams@test.com')
            """.trimIndent())
        }
        println("  ✓ Source에 새 레코드 삽입: id=$newId → 예상 Mod $expectedMod")

        // 처리 대기
        Thread.sleep(5000)

        // Target 확인
        val targetContainer = when (expectedMod) {
            0 -> targetMod0
            1 -> targetMod1
            else -> targetMod2
        }

        getConnection(targetContainer).use { conn ->
            val rs = conn.createStatement().executeQuery(
                "SELECT id, name FROM $TABLE_NAME WHERE id = $newId"
            )
            if (rs.next()) {
                println("  ✓ Target Mod ${expectedMod}에서 확인: id=${rs.getLong("id")}, name=${rs.getString("name")}")
            } else {
                println("  ⚠ Target에서 레코드를 찾지 못했습니다. (Sink 처리 대기 필요)")
            }
        }
    }

    @Test
    @Order(7)
    fun `7_마이그레이션 요약`() {
        println("\n========================================")
        println("마이그레이션 결과 요약")
        println("========================================")

        println("\n  [Source DB - Range Shards]")
        var totalSource = 0
        listOf(sourceShard1, sourceShard2, sourceShard3).forEachIndexed { idx, container ->
            val count = countRecords(container)
            totalSource += count
            println("    - Shard ${idx + 1}: ${count}건")
        }
        println("    총: ${totalSource}건")

        println("\n  [Target DB - Modular Shards]")
        var totalTarget = 0
        listOf(
            Pair(targetMod0, "Mod 0"),
            Pair(targetMod1, "Mod 1"),
            Pair(targetMod2, "Mod 2")
        ).forEach { (container, label) ->
            val count = countRecordsExcludeDeleted(container)
            totalTarget += count
            println("    - $label: ${count}건")
        }
        println("    총: ${totalTarget}건")

        println("\n  [Kafka Streams 상태]")
        println("    - State: ${streamsApp?.state()}")

        println("\n========================================")
        println("Kafka Streams 라우팅 테스트 완료!")
        println("========================================")
    }

    // ========================================
    // Helper 메서드
    // ========================================

    private fun extractId(debeziumEvent: String?): Long? {
        if (debeziumEvent == null) return null
        return try {
            val json = objectMapper.readTree(debeziumEvent)
            val payload = json.get("payload") ?: return null
            val after = payload.get("after")
            val before = payload.get("before")
            (after ?: before)?.get("id")?.asLong()
        } catch (e: Exception) { null }
    }

    private fun transformDebeziumEvent(debeziumEvent: String?): String? {
        if (debeziumEvent == null) return null
        return try {
            val json = objectMapper.readTree(debeziumEvent)
            val payload = json.get("payload") ?: return null
            val op = payload.get("op")?.asText() ?: return null

            // Kafka Connect JSON with schema 형식으로 변환
            // Debezium JDBC Sink Connector가 요구하는 형식
            val result = objectMapper.createObjectNode()

            // 스키마 정의
            val schema = objectMapper.createObjectNode()
            schema.put("type", "struct")
            schema.put("optional", false)
            val fields = objectMapper.createArrayNode()
            fields.add(objectMapper.createObjectNode().put("type", "int64").put("optional", false).put("field", "id"))
            fields.add(objectMapper.createObjectNode().put("type", "string").put("optional", true).put("field", "name"))
            fields.add(objectMapper.createObjectNode().put("type", "string").put("optional", true).put("field", "email"))
            fields.add(objectMapper.createObjectNode().put("type", "string").put("optional", true).put("field", "__deleted"))
            schema.set<com.fasterxml.jackson.databind.JsonNode>("fields", fields)
            result.set<com.fasterxml.jackson.databind.JsonNode>("schema", schema)

            // 페이로드 생성
            val payloadNode = objectMapper.createObjectNode()

            when (op) {
                "r", "c", "u" -> {
                    // READ(스냅샷), CREATE, UPDATE - after 값 사용
                    val after = payload.get("after") ?: return null
                    payloadNode.put("id", after.get("id")?.asLong())
                    payloadNode.put("name", after.get("name")?.asText())
                    payloadNode.put("email", after.get("email")?.asText())
                    payloadNode.put("__deleted", "false")
                }
                "d" -> {
                    // DELETE - before 값 사용, deleted 플래그 설정
                    val before = payload.get("before") ?: return null
                    payloadNode.put("id", before.get("id")?.asLong())
                    payloadNode.put("name", before.get("name")?.asText())
                    payloadNode.put("email", before.get("email")?.asText())
                    payloadNode.put("__deleted", "true")
                }
                else -> return null
            }

            result.set<com.fasterxml.jackson.databind.JsonNode>("payload", payloadNode)
            objectMapper.writeValueAsString(result)
        } catch (e: Exception) { null }
    }

    private fun extractIdFromTransformed(value: String?): String? {
        if (value == null) return null
        return try {
            val json = objectMapper.readTree(value)
            // Kafka Connect JSON with schema 형식: {"schema":..., "payload":{...}}
            val payload = json.get("payload") ?: json
            payload.get("id")?.asLong()?.toString()
        } catch (e: Exception) { null }
    }

    private fun extractModValue(value: String?): Int {
        if (value == null) return -1
        return try {
            val json = objectMapper.readTree(value)
            // Kafka Connect JSON with schema 형식: {"schema":..., "payload":{...}}
            val payload = json.get("payload") ?: json
            val id = payload.get("id")?.asLong() ?: return -1
            (id % 3).toInt()
        } catch (e: Exception) { -1 }
    }

    private fun createDebeziumConnector(name: String, host: String, topicPrefix: String) {
        val config = mapOf(
            "connector.class" to "io.debezium.connector.mysql.MySqlConnector",
            "tasks.max" to "1",
            "database.hostname" to host,
            "database.port" to "3306",
            "database.user" to "debezium",
            "database.password" to "dbz",
            "database.server.id" to host.hashCode().and(0xFFFF).toString(),
            "topic.prefix" to topicPrefix,
            "database.include.list" to DATABASE_NAME,
            "table.include.list" to "$DATABASE_NAME.$TABLE_NAME",
            "schema.history.internal.kafka.bootstrap.servers" to "kafka:19092",
            "schema.history.internal.kafka.topic" to "schema-history-$topicPrefix",
            "snapshot.mode" to "initial",
            "include.schema.changes" to "false"
        )

        val body = objectMapper.writeValueAsString(mapOf("name" to name, "config" to config))
        val request = Request.Builder()
            .url("$connectRestUrl/connectors")
            .post(body.toRequestBody("application/json".toMediaType()))
            .build()

        httpClient.newCall(request).execute().close()
    }

    private fun createJdbcSinkConnector(name: String, targetHost: String, topic: String): Boolean {
        // Debezium 2.x에 내장된 JDBC Sink Connector 사용
        // (io.confluent.connect.jdbc.JdbcSinkConnector는 debezium/connect 이미지에 포함되지 않음)
        val config = mapOf(
            "connector.class" to "io.debezium.connector.jdbc.JdbcSinkConnector",
            "tasks.max" to "1",
            "topics" to topic,
            "connection.url" to "jdbc:mysql://$targetHost:3306/$DATABASE_NAME",
            "connection.username" to "sink",
            "connection.password" to "sink",
            "table.name.format" to TABLE_NAME,
            "insert.mode" to "upsert",
            "primary.key.mode" to "record_value", // PK를 어디서 가져올지: record_key, record_value, kafka 중 선택
            "primary.key.fields" to "id", // record_value에서 PK로 사용할 필드명
            "schema.evolution" to "none", // 스키마 자동 변경 비활성화 (none/basic/advanced)
            // Kafka Streams가 Kafka Connect JSON with schema 형식을 생성
            "key.converter" to "org.apache.kafka.connect.storage.StringConverter",
            "value.converter" to "org.apache.kafka.connect.json.JsonConverter",
            "value.converter.schemas.enable" to "true",
            // 에러 허용
            "errors.tolerance" to "all",
            "errors.log.enable" to "true"
        )

        val body = objectMapper.writeValueAsString(mapOf("name" to name, "config" to config))
        val request = Request.Builder()
            .url("$connectRestUrl/connectors")
            .post(body.toRequestBody("application/json".toMediaType()))
            .build()

        return try {
            httpClient.newCall(request).execute().use { it.isSuccessful || it.code == 409 }
        } catch (e: Exception) { false }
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
                    json.get("connector")?.get("state")?.asText() ?: "UNKNOWN"
                } else "NOT_FOUND"
            }
        } catch (e: Exception) { "ERROR" }
    }

    private fun countMessagesInTopic(topic: String): Int {
        val consumer = createKafkaConsumer()
        consumer.subscribe(listOf(topic))

        var count = 0
        val endTime = System.currentTimeMillis() + 5000

        while (System.currentTimeMillis() < endTime) {
            val records = consumer.poll(Duration.ofMillis(500))
            count += records.count()
            if (records.isEmpty) break
        }

        consumer.close()
        return count
    }

    private fun createKafkaConsumer(): KafkaConsumer<String, String> {
        val props = Properties().apply {
            setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.bootstrapServers)
            setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
            setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
            setProperty(ConsumerConfig.GROUP_ID_CONFIG, "test-${System.currentTimeMillis()}")
            setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
            setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false")
        }
        return KafkaConsumer(props)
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

    private fun countRecordsExcludeDeleted(container: MySQLContainer<*>): Int {
        return getConnection(container).use { conn ->
            val rs = conn.createStatement().executeQuery(
                "SELECT COUNT(*) FROM $TABLE_NAME WHERE __deleted = 'false'"
            )
            if (rs.next()) rs.getInt(1) else 0
        }
    }

    @AfterAll
    fun tearDown() {
        println("\n환경 정리 중...")
        streamsApp?.close(Duration.ofSeconds(5))
        adminClient.close()
        kafkaConnect.stop()
        listOf(sourceShard1, sourceShard2, sourceShard3).forEach { it.stop() }
        listOf(targetMod0, targetMod1, targetMod2).forEach { it.stop() }
        kafka.stop()
        network.close()
        println("완료!")
    }
}
