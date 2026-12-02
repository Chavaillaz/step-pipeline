package com.chavaillaz.pipeline;

import static java.io.File.pathSeparator;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.StringWriter;
import java.lang.module.Configuration;
import java.lang.module.ModuleFinder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import javax.tools.JavaCompiler;
import javax.tools.StandardJavaFileManager;
import javax.tools.ToolProvider;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

@DisplayName("Module")
class ModuleTest {

    /**
     * The jars a module using the library with Reactor reads, found on the class path the tests run on.
     */
    static final List<String> JARS = List.of("slf4j-api-", "jspecify-", "reactor-core-", "reactive-streams-");

    @TempDir
    Path folder;

    static List<Path> modulePath() {
        List<Path> entries = Stream.of(System.getProperty("java.class.path").split(pathSeparator))
                .map(Path::of)
                .toList();
        Path library = entries.stream()
                .filter(entry -> Files.exists(entry.resolve("module-info.class")))
                .findFirst()
                .orElseThrow(() -> new AssertionError("No compiled module on " + entries));
        List<Path> jars = JARS.stream()
                .map(name -> entries.stream()
                        .filter(entry -> entry.getFileName().toString().startsWith(name))
                        .findFirst()
                        .orElseThrow(() -> new AssertionError("No " + name + " on " + entries)))
                .toList();
        return Stream.concat(Stream.of(library), jars.stream()).toList();
    }

    @Test
    @DisplayName("Lets a module use the library with Reactor alone, the other integrations being absent")
    void needsOnlyIntegrationsUsed() throws Exception {
        Path sources = folder.resolve("sources/consumer");
        Files.createDirectories(sources.resolve("example"));
        Path descriptor = Files.writeString(sources.resolve("module-info.java"), """
                module consumer {
                    requires com.chavaillaz.pipeline;
                    requires reactor.core;
                    exports example;
                }
                """, UTF_8);
        Path consumer = Files.writeString(sources.resolve("example/Consumer.java"), """
                package example;

                import com.chavaillaz.pipeline.PipelineOptions;
                import com.chavaillaz.pipeline.reactor.ReactorPipeline;
                import reactor.core.publisher.Mono;

                public class Consumer {
                    public static Integer run() {
                        return ReactorPipeline.<String>builder("consumer")
                                .options(PipelineOptions.builder().summaryWriter(report -> { }).build())
                                .map("parse", Integer::parseInt)
                                .flatMap("double", value -> Mono.just(value * 2))
                                .build()
                                .run("21")
                                .block();
                    }
                }
                """, UTF_8);
        List<Path> modules = modulePath();
        Path compiled = folder.resolve("compiled");
        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        StringWriter errors = new StringWriter();
        boolean success;
        try (StandardJavaFileManager files = compiler.getStandardFileManager(null, null, UTF_8)) {
            success = compiler.getTask(errors, files, null, List.of(
                            "--module-path", String.join(pathSeparator, modules.stream().map(Path::toString).toList()),
                            "--module-source-path", folder.resolve("sources").toString(),
                            "-d", compiled.toString()),
                    null, files.getJavaFileObjects(descriptor, consumer)).call();
        }
        assertThat(success).as(errors.toString()).isTrue();

        ModuleFinder finder = ModuleFinder.of(Stream.concat(Stream.of(compiled), modules.stream()).toArray(Path[]::new));
        Configuration configuration = ModuleLayer.boot().configuration()
                .resolve(finder, ModuleFinder.of(), Set.of("consumer"));
        ModuleLayer layer = ModuleLayer.boot().defineModulesWithOneLoader(configuration,
                ClassLoader.getPlatformClassLoader());
        Class<?> type = layer.findLoader("consumer").loadClass("example.Consumer");

        assertThat(type.getMethod("run").invoke(null)).isEqualTo(42);
        assertThat(configuration.findModule("io.smallrye.mutiny")).isEmpty();
        assertThat(configuration.findModule("io.opentelemetry.api")).isEmpty();
        assertThat(configuration.findModule("micrometer.observation")).isEmpty();
    }

}
