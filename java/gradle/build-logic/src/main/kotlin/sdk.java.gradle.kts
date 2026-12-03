import org.gradle.api.tasks.testing.logging.TestExceptionFormat

plugins {
    `java-library`
    checkstyle
    pmd
    alias(libs.plugins.collibra.java)
}

java {
    toolchain { languageVersion.set(JavaLanguageVersion.of(21)) }
    withSourcesJar()
    withJavadocJar()
}

tasks.withType<JavaCompile>().configureEach {
    options.encoding = "UTF-8"
    options.release.set(21)
    options.compilerArgs.addAll(listOf("-parameters", "-Xlint:all,-processing,-serial"))
}

checkstyle {
    configFile = rootProject.layout.projectDirectory.file("gradle/static-analysis/checkstyle-config.xml").asFile
    isIgnoreFailures = false
}

pmd {
    ruleSets = emptyList()
    ruleSetFiles = files(rootProject.layout.projectDirectory.file("gradle/static-analysis/pmd-ruleset.xml"))
    isIgnoreFailures = false
}

extra.set("spotlessJavaTargetExclude", "build/**,src/generated/**")

tasks.withType<Test>().configureEach {
    useJUnitPlatform()
    testLogging {
        exceptionFormat = TestExceptionFormat.FULL
        events("failed")
    }
}
