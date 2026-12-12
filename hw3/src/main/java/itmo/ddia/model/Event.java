package itmo.ddia.model;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.ResolverStyle;
import java.util.Locale;

public record Event(
        long eventId,
        int userId,
        EventType type,
        LocalDateTime producedAt,
        BigDecimal amount
) {

    public static final String CSV_HEADER = "event_id,user_id,type,produced_at,amount";
    public static final DateTimeFormatter CSV_DATE = DateTimeFormatter
            .ofPattern("uuuu-MM-dd HH:mm:ss", Locale.ROOT)
            .withResolverStyle(ResolverStyle.STRICT);

    public String toCsv() {
        return eventId + "," +
                userId + "," +
                type.name().toLowerCase(Locale.ROOT) + "," +
                producedAt.format(CSV_DATE) + "," +
                amount.toPlainString();
    }
}
