plugins {
    id("java")
    id("com.gradleup.shadow") version "8.3.5"
    application
}

group = "org.shilka"
version = "1.0-SNAPSHOT"

java {
    sourceCompatibility = JavaVersion.VERSION_25
    targetCompatibility = JavaVersion.VERSION_25
}

application {
    mainClass.set("org.shilka.server.ShilkaServer")
}

repositories {
    mavenCentral()
}

dependencies {
    // Minestom - lightweight Minecraft server library
    implementation("net.minestom:minestom:2026.01.08-1.21.11")

    // Configuration library
    implementation("org.yaml:snakeyaml:2.2")

    // Logging
    implementation("ch.qos.logback:logback-classic:1.5.6")

    // Annotations
    compileOnly("org.jetbrains:annotations:24.1.0")

    // Testing
    testImplementation(platform("org.junit:junit-bom:5.10.0"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.withType<JavaCompile> {
    options.encoding = "UTF-8"
}

tasks.test {
    useJUnitPlatform()
}

tasks.jar {
    manifest {
        attributes["Main-Class"] = "org.shilka.server.ShilkaServer"
    }
}

tasks.shadowJar {
    archiveClassifier.set("")
    mergeServiceFiles()
}
