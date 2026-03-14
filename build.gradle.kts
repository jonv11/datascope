/*
 * datascope — Spark Dataset lifecycle management library
 * Scala 2.12.18 / Spark 3.5.1 / Java 17
 */

plugins {
    scala
}

repositories {
    mavenCentral()
}

dependencies {
    // Scala standard library — required at runtime for library consumers
    implementation(libs.scala.library)

    // SLF4J API — Spark ships a compatible implementation; declare API only
    implementation(libs.slf4j.api)

    // Spark is compileOnly: consumers supply their own Spark runtime
    compileOnly(libs.spark.core)
    compileOnly(libs.spark.sql)

    // Test dependencies — Spark must be on the full test runtime classpath
    testImplementation(libs.scalatest)
    testImplementation(libs.scalatestplus.junit)
    // junit4 is compileOnly in scalatestplus-junit's POM; Gradle does not
    // promote it automatically, so we declare it explicitly
    testImplementation(libs.junit4)
    testImplementation(libs.spark.core)
    testImplementation(libs.spark.sql)
}

// Scala 2.12 targets JVM 8 bytecode (max supported by scalac 2.12).
// We run the Scala compiler and tests on JDK 17, but emit JVM 8 compatible class files.
tasks.withType<ScalaCompile> {
    // Run the Zinc/Scala compiler under JDK 17
    javaLauncher.set(javaToolchains.launcherFor {
        languageVersion.set(JavaLanguageVersion.of(17))
    })
    // Clear the Java --release flag that Gradle would otherwise infer from the toolchain;
    // Scala 2.12's -target only accepts up to jvm-1.8
    options.release.set(null as Int?)
    scalaCompileOptions.additionalParameters = listOf(
        "-target:jvm-1.8",
        "-feature",
        "-deprecation"
    )
}

tasks.withType<Test> {
    useJUnit()

    // Run tests under JDK 17
    javaLauncher.set(javaToolchains.launcherFor {
        languageVersion.set(JavaLanguageVersion.of(17))
    })

    testLogging {
        showStandardStreams = true
        events("passed", "failed", "skipped")
    }

    // Java 17 module system: Spark local mode uses reflection to access
    // internal JDK APIs that are now module-protected. These --add-opens
    // flags replicate what spark-submit injects automatically in production.
    jvmArgs(
        "--add-opens=java.base/java.lang=ALL-UNNAMED",
        "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
        "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
        "--add-opens=java.base/java.io=ALL-UNNAMED",
        "--add-opens=java.base/java.net=ALL-UNNAMED",
        "--add-opens=java.base/java.nio=ALL-UNNAMED",
        "--add-opens=java.base/java.util=ALL-UNNAMED",
        "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
        "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
        "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
        "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
        "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
        "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
        "--add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED"
    )
}
