plugins {
    kotlin("jvm") version "2.1.10"
}

group = "org.example"
version = "1.0-SNAPSHOT"

repositories {
    mavenCentral()
}

dependencies {
    testImplementation(kotlin("test"))
    // kafka 3.9.0 까지는 취약점 존재
    testImplementation("org.apache.kafka:kafka-clients:4.1.0")
    testImplementation("io.confluent.parallelconsumer:parallel-consumer-core:0.5.3.3")
    // kafka 1.21.3 -> testcontainers 1.21.3 -> commons-compress 1.24.0 (취약점 존재)
    testImplementation("org.testcontainers:testcontainers:2.0.1")
    testImplementation("org.testcontainers:kafka:1.21.3")
    testImplementation("org.testcontainers:mysql:1.21.3")
    testImplementation("org.slf4j:slf4j-simple:2.0.16")
    testImplementation("org.junit.jupiter:junit-jupiter:6.0.1")

    // MySQL JDBC Driver
    testImplementation("com.mysql:mysql-connector-j:9.1.0")

    // HTTP Client for Kafka Connect REST API
    testImplementation("com.squareup.okhttp3:okhttp:4.12.0")

    // JSON parsing
    testImplementation("com.fasterxml.jackson.module:jackson-module-kotlin:2.18.2")

    // Kafka Streams (kafka-clients와 동일한 버전 사용 필수)
    testImplementation("org.apache.kafka:kafka-streams:4.1.0")
}

tasks.test {
    useJUnitPlatform()
    systemProperty("org.slf4j.simpleLogger.showDateTime", true)
    systemProperty("org.slf4j.simpleLogger.dateTimeFormat", "yyyy-MM-dd HH:mm:ss.SSS")
    systemProperty("org.slf4j.simpleLogger.defaultLogLevel", "WARN")
    // 카프카 로그가 보고 싶으면 레벨을 적절히 변경한다.
    systemProperty("org.slf4j.simpleLogger.log.org.apache.kafka", "WARN")

    // 테스트 출력 표시
    testLogging {
        showStandardStreams = true
        events("passed", "skipped", "failed")
    }
}
kotlin {
    jvmToolchain(21)
}