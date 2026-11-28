package ru.itmo.highload.verify;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import ru.itmo.highload.event.Event;

class VerificationAnalyzerTest {
    @Test
    void poisonInDeadLetterTopicClosesSequenceGap() {
        Event first = event("user", 1, false);
        Event second = event("user", 2, true);
        Event third = event("user", 3, false);
        var report = VerificationAnalyzer.analyze(List.of(first, second, third), List.of(first, third), List.of(second), 7);
        assertThat(report.passed(true)).isTrue();
        assertThat(report.discardedDuplicates()).isEqualTo(7);
        assertThat(report.users().getFirst().missingSequences()).isZero();
    }

    @Test
    void detectsMissingTailAndEntireMissingUser() {
        Event first = event("user", 1, false);
        Event tail = event("user", 2, false);
        Event other = event("other", 1, false);
        var report = VerificationAnalyzer.analyze(List.of(first, tail, other), List.of(first), List.of(), 0);
        assertThat(report.missingEvents()).isEqualTo(2);
        assertThat(report.users()).allSatisfy(user -> assertThat(user.missingSequences()).isEqualTo(1));
        assertThat(report.complete()).isFalse();
    }

    @Test
    void countsNonAdjacentLateEventsAgainstAllEarlierWrites() {
        Event first = event("user", 1, false);
        Event second = event("user", 2, false);
        Event third = event("user", 3, false);
        var report = VerificationAnalyzer.analyze(List.of(first, second, third), List.of(third, first, second), List.of(), 0);
        assertThat(report.orderViolations()).isEqualTo(2);
        assertThat(report.passed(true)).isFalse();
        assertThat(report.passed(false)).isTrue();
    }

    @Test
    void permitsRepeatedDeadLettersButReportsThem() {
        Event poison = event("user", 1, true);
        var report = VerificationAnalyzer.analyze(List.of(poison), List.of(), List.of(poison, poison), 0);
        assertThat(report.passed(true)).isTrue();
        assertThat(report.deadLetters()).isEqualTo(1);
        assertThat(report.deadLetterDuplicates()).isEqualTo(1);
    }

    @Test
    void healthyEventInDltAndPoisonInSinkAreErrors() {
        Event healthy = event("user", 1, false);
        Event poison = event("user", 2, true);
        var report = VerificationAnalyzer.analyze(List.of(healthy, poison), List.of(poison), List.of(healthy), 0);
        assertThat(report.invalidEvents()).isEqualTo(2);
        assertThat(report.complete()).isFalse();
    }

    @Test
    void differentUuidWithSameSequenceDoesNotHideMissingEvent() {
        Event original = event("user", 1, false);
        var report = VerificationAnalyzer.analyze(List.of(original), List.of(event("user", 1, false)), List.of(), 0);
        assertThat(report.missingEvents()).isEqualTo(1);
        assertThat(report.unexpectedEvents()).isEqualTo(1);
    }

    @Test
    void changedPayloadCannotPassVerification() {
        Event original = event("user", 1, false);
        Event changed = new Event(original.eventId(), original.userId(), original.type(), original.seq(),
                original.producedAt(), Map.of("changed", true));
        var report = VerificationAnalyzer.analyze(List.of(original), List.of(changed), List.of(), 0);
        assertThat(report.invalidEvents()).isEqualTo(1);
        assertThat(report.missingEvents()).isEqualTo(1);
    }

    @Test
    void emptyRunDoesNotPass() {
        assertThat(VerificationAnalyzer.analyze(List.of(), List.of(), List.of(), 0).complete()).isFalse();
    }

    private Event event(String user, long sequence, boolean poison) {
        return new Event(UUID.randomUUID(), user, "page_view", sequence, Instant.EPOCH, Map.of("poison", poison));
    }
}
