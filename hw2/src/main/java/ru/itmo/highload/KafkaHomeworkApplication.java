package ru.itmo.highload;

import java.time.OffsetDateTime;
import java.util.Set;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ConfigurableApplicationContext;
import ru.itmo.highload.verify.Verifier;

@SpringBootApplication
@EnableConfigurationProperties(LabProperties.class)
public class KafkaHomeworkApplication {
    public static void main(String[] args) {
        String role = System.getenv().getOrDefault("APP_ROLE", "consumer");
        if (args.length > 0 && !args[0].startsWith("--")) {
            role = args[0];
        }
        if (role.equals("verify")) {
            String login = System.getenv().getOrDefault("GITHUB_LOGIN", "");
            System.out.printf("%s %s%n", login.isBlank() ? "GITHUB_LOGIN_UNSET" : login, OffsetDateTime.now());
            if (login.isBlank() || login.equals("your-github-login")) {
                System.err.println("Set GITHUB_LOGIN to your real GitHub login.");
                System.exit(2);
            }
        }
        if (!Set.of("producer", "consumer", "verify").contains(role)) {
            throw new IllegalArgumentException("Role must be producer, consumer or verify");
        }
        SpringApplication application = new SpringApplication(KafkaHomeworkApplication.class);
        application.setAdditionalProfiles(role);
        if (role.equals("verify")) {
            int exitCode;
            try (ConfigurableApplicationContext context = application.run(args)) {
                exitCode = context.getBean(Verifier.class).verify();
            } catch (Exception exception) {
                System.err.println("VERIFY_ERROR: " + exception.getMessage());
                exitCode = 2;
            }
            System.exit(exitCode);
        } else {
            application.run(args);
        }
    }
}
