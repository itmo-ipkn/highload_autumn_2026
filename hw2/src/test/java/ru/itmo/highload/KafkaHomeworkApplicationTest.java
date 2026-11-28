package ru.itmo.highload;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class KafkaHomeworkApplicationTest {
    @TempDir
    Path temporaryDirectory;

    @Test
    void missingLoginExitsBeforeStartingSpring() throws Exception {
        ProcessResult result = runVerify(Map.of("GITHUB_LOGIN", ""));

        assertThat(result.exitCode()).isEqualTo(2);
        assertThat(result.stdout()).startsWith("GITHUB_LOGIN_UNSET ").hasLineCount(1);
        assertThat(result.stderr()).contains("Set GITHUB_LOGIN to your real GitHub login.");
    }

    @Test
    void startupFailureUsesErrorExitCode() throws Exception {
        ProcessResult result = runVerify(Map.of("GITHUB_LOGIN", "local-validation",
                "SPRING_CONFIG_LOCATION", "classpath:missing-homework-config.yaml"));

        assertThat(result.exitCode()).isEqualTo(2);
        assertThat(result.stdout()).startsWith("local-validation ");
        assertThat(result.stderr()).contains("VERIFY_ERROR:", "missing-homework-config.yaml");
    }

    private ProcessResult runVerify(Map<String, String> environment) throws Exception {
        Path stdout = temporaryDirectory.resolve("stdout.txt");
        Path stderr = temporaryDirectory.resolve("stderr.txt");
        String executable = System.getProperty("os.name").startsWith("Windows") ? "java.exe" : "java";
        var builder = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", executable).toString(),
                "-cp", System.getProperty("java.class.path"), KafkaHomeworkApplication.class.getName(), "verify");
        builder.environment().putAll(environment);
        builder.redirectOutput(stdout.toFile());
        builder.redirectError(stderr.toFile());
        Process process = builder.start();
        try {
            assertThat(process.waitFor(30, TimeUnit.SECONDS)).as("verify process completed").isTrue();
            return new ProcessResult(process.exitValue(), Files.readString(stdout, StandardCharsets.UTF_8),
                    Files.readString(stderr, StandardCharsets.UTF_8));
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
                process.waitFor(5, TimeUnit.SECONDS);
            }
        }
    }

    private record ProcessResult(int exitCode, String stdout, String stderr) {
    }
}
