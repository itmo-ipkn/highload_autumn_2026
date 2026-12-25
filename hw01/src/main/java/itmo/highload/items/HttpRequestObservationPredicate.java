package itmo.highload.items;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationPredicate;
import org.springframework.http.server.observation.ServerRequestObservationContext;
import org.springframework.stereotype.Component;

@Component
final class HttpRequestObservationPredicate implements ObservationPredicate {
    @Override
    public boolean test(String name, Observation.Context context) {
        if (!(context instanceof ServerRequestObservationContext server)) {
            return true;
        }

        String path = server.getCarrier().getServletPath();
        return !path.equals("/health") && !path.startsWith("/health/")
                && !path.equals("/metrics") && !path.equals("/handlers");
    }
}
