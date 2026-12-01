plugins {
    kotlin("jvm") version "2.3.21"
    application
}

repositories {
    mavenCentral()
}

dependencies {
    compileOnly("org.apache.hadoop:hadoop-client-api:3.5.0")
}

kotlin {
    jvmToolchain(17)
}

application {
    mainClass = "io.github.dmuscipula.bigdatalab.GenerateEventsKt"
    applicationDefaultJvmArgs = listOf("-Xmx256m")
}
