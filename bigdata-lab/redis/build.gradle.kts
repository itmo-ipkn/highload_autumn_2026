plugins {
    kotlin("jvm") version "2.3.21"
    application
}

repositories {
    mavenCentral()
}

dependencies {
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.10.2")
    implementation("redis.clients:jedis:8.1.0")
    runtimeOnly("org.slf4j:slf4j-nop:1.7.36")
}

kotlin {
    jvmToolchain(21)
}

application {
    mainClass = "io.github.dmuscipula.bigdatalab.redis.RateLimitLoadKt"
}
