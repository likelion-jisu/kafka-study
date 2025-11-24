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
    testImplementation("org.slf4j:slf4j-simple:2.0.16")
    testImplementation("org.junit.jupiter:junit-jupiter:6.0.1")
}

tasks.test {
    useJUnitPlatform()
    systemProperty("org.slf4j.simpleLogger.showDateTime", true)
    systemProperty("org.slf4j.simpleLogger.dateTimeFormat", "yyyy-MM-dd HH:mm:ss.SSS")
    systemProperty("org.slf4j.simpleLogger.defaultLogLevel", "WARN")
    // 카프카 로그가 보고 싶으면 레벨을 적절히 변경한다.
    systemProperty("org.slf4j.simpleLogger.log.org.apache.kafka", "WARN")
}
kotlin {
    jvmToolchain(21)
}