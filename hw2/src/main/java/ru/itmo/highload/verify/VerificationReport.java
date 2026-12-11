package ru.itmo.highload.verify;

import java.util.List;

public record VerificationReport(int generated, int processed, int deadLetters, int deadLetterDuplicates,
                                 long discardedDuplicates, long missingEvents, long unexpectedEvents,
                                 long invalidEvents, long orderViolations, List<UserResult> users) {
    public boolean complete() {
        return generated > 0 && missingEvents == 0 && unexpectedEvents == 0 && invalidEvents == 0
                && users.stream().allMatch(user -> user.missingSequences() == 0);
    }

    public boolean passed(boolean expectOrder) {
        return complete() && (!expectOrder || orderViolations == 0);
    }

    public record UserResult(String userId, long expected, long accounted, long missingSequences,
                             long orderViolations) {
    }
}
