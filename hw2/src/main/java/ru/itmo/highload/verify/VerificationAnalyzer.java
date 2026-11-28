package ru.itmo.highload.verify;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import ru.itmo.highload.event.Event;
import ru.itmo.highload.verify.VerificationReport.UserResult;

public final class VerificationAnalyzer {
    private VerificationAnalyzer() {
    }

    public static VerificationReport analyze(List<Event> generated, List<Event> processedInOrder,
                                             List<Event> deadLetters, long discardedDuplicates) {
        Map<UUID, Event> expected = new HashMap<>();
        Map<String, Long> expectedMax = new TreeMap<>();
        long invalid = 0;
        Set<String> expectedPositions = new HashSet<>();
        for (Event event : generated) {
            if (expected.putIfAbsent(event.eventId(), event) != null
                    || !expectedPositions.add(event.userId() + ":" + event.seq())) {
                invalid++;
            }
            expectedMax.merge(event.userId(), event.seq(), Math::max);
        }

        Map<String, Long> highestProcessed = new HashMap<>();
        Map<String, Long> orderViolations = new HashMap<>();
        Map<String, Set<Long>> accountedSequences = new HashMap<>();
        Set<UUID> processedIds = new HashSet<>();
        Set<UUID> deadLetterIds = new HashSet<>();
        Set<UUID> accountedIds = new HashSet<>();
        long unexpected = 0;
        int repeatedDeadLetters = 0;

        for (Event event : processedInOrder) {
            if (!processedIds.add(event.eventId()) || event.poison()) {
                invalid++;
            }
            if (event.seq() < highestProcessed.getOrDefault(event.userId(), 0L)) {
                orderViolations.merge(event.userId(), 1L, Long::sum);
            }
            highestProcessed.merge(event.userId(), event.seq(), Math::max);
        }
        for (Event event : deadLetters) {
            if (!deadLetterIds.add(event.eventId())) {
                repeatedDeadLetters++;
            }
            if (!event.poison() || processedIds.contains(event.eventId())) {
                invalid++;
            }
        }
        List<Event> allResults = new ArrayList<>(processedInOrder);
        allResults.addAll(deadLetters);
        for (Event event : allResults) {
            Event original = expected.get(event.eventId());
            if (original == null) {
                unexpected++;
            } else if (!original.equals(event)) {
                invalid++;
            } else {
                accountedIds.add(event.eventId());
                accountedSequences.computeIfAbsent(event.userId(), ignored -> new HashSet<>()).add(event.seq());
            }
        }

        List<UserResult> users = new ArrayList<>();
        expectedMax.forEach((user, maximum) -> {
            Set<Long> sequences = accountedSequences.getOrDefault(user, Set.of());
            users.add(new UserResult(user, maximum, sequences.size(), maximum - sequences.size(),
                    orderViolations.getOrDefault(user, 0L)));
        });
        return new VerificationReport(generated.size(), processedIds.size(), deadLetterIds.size(),
                repeatedDeadLetters, discardedDuplicates, expected.size() - accountedIds.size(),
                unexpected, invalid, orderViolations.values().stream().mapToLong(Long::longValue).sum(),
                List.copyOf(users));
    }
}
