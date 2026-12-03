import com.netflix.graphql.dgs.codegen.gradle.GenerateJavaTask

plugins {
    id("sdk.java")
    alias(libs.plugins.dgs.codegen)
}

// The GraphQL schema and operations are shared with the Go SDK and live in internal/schema.
val schemaDir = rootProject.layout.projectDirectory.dir("../internal/schema")
// The generated model classes are committed, like generated.go in the Go SDK: the nightly workflow
// regenerates them from the freshly fetched schema (`make gql-java`), so a normal build needs
// neither the schema nor the code generator.
val generatedDir = layout.projectDirectory.dir("src/generated/java")

dependencies {
    api(platform(libs.jackson.bom))
    api(libs.jackson.databind)
    implementation(libs.jackson.datatype.jsr310)
    implementation(libs.jackson.dataformat.yaml)
    api(libs.slf4j.api)

    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.platform.launcher)
    testImplementation(libs.assertj.core)
    testImplementation(libs.wiremock)
    testImplementation(libs.graphql.java)
    testRuntimeOnly(libs.slf4j.simple)
}

// DGS codegen reads every .graphql file below its schema path, so it gets its own copy of the schema. The
// server schema declares some non-null Boolean defaults as `False`/`True`, which is not valid GraphQL and
// would be generated as `boolean.False`; they are normalised here.
val dgsSchemaDir = layout.buildDirectory.dir("dgs-schema")
val prepareDgsSchema by
    tasks.registering(Copy::class) {
        from(schemaDir.file("schema.graphql"))
        into(dgsSchemaDir)
        filter { line ->
            line.replace(Regex("""= False(\s|$)"""), "= false$1").replace(Regex("""= True(\s|$)"""), "= true$1")
        }
    }

tasks.named<GenerateJavaTask>("generateJava") {
    dependsOn(prepareDgsSchema)
    schemaPaths = mutableListOf(dgsSchemaDir.get().asFile.absolutePath)
    // Data types land in <packageName>.<subPackageNameTypes> = com.collibra.dataaccess.sdk.types.
    packageName = "com.collibra.dataaccess.sdk"
    subPackageNameTypes = "types"
    generateClient = false
    generateDataTypes = true
    typeMapping =
        mutableMapOf(
            "Time" to "java.time.Instant",
            "Duration" to "java.lang.Long",
            "UUID" to "java.util.UUID",
            "Any" to "java.lang.Object",
            "SyncConfiguration" to "com.collibra.dataaccess.sdk.types.SyncConfiguration",
            "SemVer" to "java.lang.String",
            "PermissionAction" to "java.lang.String",
            "PermissionScope" to "java.lang.String",
        )
}

// The DGS plugin wires its build output into the main source set and makes compileJava depend on generateJava.
// The generated classes are committed instead, so a normal build needs neither the schema nor the generator:
// `updateGeneratedSources` (make gql-java) copies a fresh generation into src/generated/java.
sourceSets.main { java.setSrcDirs(listOf("src/main/java", generatedDir)) }

tasks.named("compileJava") { setDependsOn(dependsOn.filterNot { it.toString().contains("generateJava") }) }

val updateGeneratedSources by
    tasks.registering(Sync::class) {
        dependsOn("generateJava")
        from(layout.buildDirectory.dir("generated/sources/dgs-codegen")) { exclude("**/DgsConstants.java") }
        into(generatedDir)
    }

tasks.test { systemProperty("schema.file", schemaDir.file("schema.graphql").asFile.absolutePath) }

// The shared operations are concatenated into one resource and assembled into documents at runtime
// (see
// OperationRegistry), so no directory listing of the jar is needed.
val bundleOperations by tasks.registering {
    val queries = schemaDir.dir("queries")
    val bundle = layout.buildDirectory.file("generated/resources/com/collibra/dataaccess/sdk/operations.graphql")
    inputs.dir(queries).withPropertyName("queries")
    outputs.file(bundle)
    doLast {
        val files = queries.asFile.listFiles { f -> f.extension == "graphql" }!!.sortedBy { it.name }
        bundle.get().asFile.apply {
            parentFile.mkdirs()
            writeText(files.joinToString("\n\n") { it.readText() })
        }
    }
}

tasks.processResources { from(bundleOperations) { into("com/collibra/dataaccess/sdk") } }

tasks.jar {
    manifest {
        attributes(
            "Implementation-Title" to "Collibra Data Access SDK",
            "Implementation-Version" to project.version,
            "Automatic-Module-Name" to "com.collibra.dataaccess.sdk",
        )
    }
}

tasks.withType<Javadoc>().configureEach {
    (options as StandardJavadocDocletOptions).addStringOption("Xdoclint:none", "-quiet")
}

// Generated sources are not hand-formatted or analysed.

// Publishing comes from the Collibra java plugin (publication `collibraJava`, default repository `collibra-ci`).
// The artifact is com.collibra.dataaccess:data-access-sdk; the SCM details point at the repository root.
base.archivesName = "data-access-sdk"

publishing { publications.withType<MavenPublication>().configureEach { artifactId = "data-access-sdk" } }

collibraJavaConfig { publishing { scmInfo { repositoryName = "data-access-go-sdk" } } }

// End-to-end tests need a live server (COLLIBRA_URL, COLLIBRA_USER, COLLIBRA_PASSWORD) and are run
// on request.
tasks.test { useJUnitPlatform { excludeTags("e2e") } }

tasks.register<Test>("e2eTest") {
    description = "Runs the end-to-end tests against COLLIBRA_URL, as COLLIBRA_USER with COLLIBRA_PASSWORD."
    group = "verification"
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    useJUnitPlatform { includeTags("e2e") }
    outputs.upToDateWhen { false }
    testLogging { showStandardStreams = true }
}
