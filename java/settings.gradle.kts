rootProject.name = "data-access-sdk-java"

pluginManagement { includeBuild("gradle/build-logic") }

include("sdk")

// The Java SDK is versioned with the Go SDK: the version comes from the repository's `vX.Y.Z` tags.
// On a tagged commit it is the tag without the `v`; otherwise it is the next patch version of the
// latest tag with `-SNAPSHOT`. Override with `-PforceVersion=...`. Needs the tags (fetch-depth: 0 in CI).
val gitVersion: String =
    providers
        .exec {
            commandLine("git", "describe", "--tags", "--match", "v[0-9]*.[0-9]*.[0-9]*", "--long")
            workingDir = settings.settingsDir
            isIgnoreExitValue = true
        }
        .standardOutput
        .asText
        .map { out ->
            val m = Regex("""^v(\d+)\.(\d+)\.(\d+)-(\d+)-g[0-9a-f]+""").find(out.trim())
            when {
                m == null -> "0.0.0-SNAPSHOT"
                m.groupValues[4] == "0" -> "${m.groupValues[1]}.${m.groupValues[2]}.${m.groupValues[3]}"
                else -> "${m.groupValues[1]}.${m.groupValues[2]}.${m.groupValues[3].toInt() + 1}-SNAPSHOT"
            }
        }
        .get()

settings.gradle.settingsEvaluated {
    settings.gradle.beforeProject { version = findProperty("forceVersion") ?: gitVersion }
}
