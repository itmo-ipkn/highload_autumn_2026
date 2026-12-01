plugins {
    kotlin("jvm") version "2.3.21"
    application
}

repositories {
    mavenCentral()
}

kotlin {
    jvmToolchain(17)
}

application {
    mainClass = "io.github.dmuscipula.bigdatalab.GenerateEventsKt"
    applicationDefaultJvmArgs = listOf("-Xmx256m")
}
