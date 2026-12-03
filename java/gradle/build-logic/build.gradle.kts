plugins {
    `kotlin-dsl`
    `kotlin-dsl-precompiled-script-plugins`
}

repositories {
    val repoUri = project.property("repoUri") as String
    val repoUsername = project.property("repoUsername") as String
    val repoPassword = project.property("repoPassword") as String
    maven {
        name = "collibra-gradle-plugins"
        url = uri("$repoUri/gradle-plugins-group")
        credentials {
            username = repoUsername
            password = repoPassword
        }
    }
}

dependencies { implementation(plugin(libs.plugins.collibra.java)) }

// workaround for https://github.com/gradle/gradle/issues/17963
fun DependencyHandler.plugin(plugin: Provider<PluginDependency>): ExternalModuleDependency =
    plugin.get().let { plugin(it.pluginId, it.version.toString()) }

fun DependencyHandler.plugin(id: String, version: String): ExternalModuleDependency =
    create("$id:$id.gradle.plugin:$version") as ExternalModuleDependency
