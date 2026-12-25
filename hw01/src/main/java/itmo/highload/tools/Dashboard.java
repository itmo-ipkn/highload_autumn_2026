package itmo.highload.tools;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;

import static java.util.Map.of;

public final class Dashboard {
    record Route(String method, String path) {}

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private static final String TIMER = "http_server_requests_seconds";
    private static final Map<String,String> SOURCE = of("type", "prometheus", "uid", env("DATASOURCE_UID"));

    private static String env(String name) {
        var value = System.getenv(name);
        if (value == null || value.isBlank()) throw new IllegalArgumentException("Missing " + name);
        return value;
    }

    private static String send(HttpRequest.Builder request) throws Exception {
        var response = HTTP.send(request.timeout(Duration.ofSeconds(15)).build(),
                                 HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() / 100 != 2) {
            throw new IllegalStateException("HTTP " + response.statusCode() + ": " + response.body());
        }
        return response.body();
    }

    private static Object variable(String name, String label) {
        String query = "label_values(" + TIMER + "_count{job=\"items\"}, " + name + ")";
        return Map.ofEntries(
                Map.entry("type", "query"), Map.entry("name", name), Map.entry("label", label),
                Map.entry("datasource", SOURCE), Map.entry("query", query), Map.entry("refresh", 2),
                Map.entry("multi", true), Map.entry("includeAll", true), Map.entry("allValue", ".*"),
                Map.entry("sort", 1), Map.entry("options", List.of()),
                Map.entry("current", of("text", List.of("All"), "value", List.of("$__all"))));
    }

    private static Object target(String ref, String expr, String legend) {
        return of("refId", ref, "datasource", SOURCE, "expr", expr, "range", true,
                  "legendFormat", legend, "editorMode", "code");
    }

    private static Object panel(int index, String title, String unit, List<Object> targets) {
        var style = of("drawStyle", "line", "lineWidth", 2, "fillOpacity", 10, "showPoints", "never");
        var defaults = of("unit", unit, "min", 0, "custom", style, "color", of("mode","palette-classic"));
        return of("type", "timeseries", "id", index + 1, "title", title, "datasource", SOURCE,
                  "gridPos", of("x", index % 3 * 8, "y", index / 3 * 8, "w", 8, "h", 8),
                  "fieldConfig", of("defaults", defaults, "overrides", List.of()),
                  "options", of("legend", of("displayMode","list", "placement","bottom",
                                              "showLegend",true, "calcs",List.of("lastNotNull")),
                                "tooltip", of("mode","multi")), "targets", targets);
    }

    private static List<Object> panels(Route[] routes) throws Exception {
        List<Object> result = new ArrayList<>();
        for (var route : routes) {
            String title = route.method() + " " + route.path();
            String filter = "job=\"items\",datacenter=~\"$datacenter\",pod_id=~\"$pod_id\",method="
                    + JSON.writeValueAsString(route.method()) + ",uri=" + JSON.writeValueAsString(route.path());
            String buckets = "sum by (le) (rate(" + TIMER + "_bucket{" + filter + "}[1m]))";
            var latency = new ArrayList<>();
            for (int q : List.of(50, 95, 99)) {
                latency.add(target("P" + q, "histogram_quantile(0." + q + ", " + buckets + ")", "p" + q));
            }
            result.add(panel(result.size(), title + " · Время ответа", "s", latency));
            result.add(panel(result.size(), title + " · RPS", "reqps",
                    List.of(target("A", "sum(rate(" + TIMER + "_count{" + filter + "}[1m]))", "Запросы/с"))));
            result.add(panel(result.size(), title + " · Ошибки по коду", "reqps", List.of(
                    target("A", "sum by (status) (rate(" + TIMER + "_count{" + filter
                            + ",status=~\"[45]..\"}[1m]))", "HTTP {{status}}"))));
        }
        return result;
    }

    public static void main(String[] args) throws Exception {
        String json = send(HttpRequest.newBuilder(URI.create(env("APP_URL") + "/handlers")).GET());
        Route[] routes = JSON.readValue(json, Route[].class);
        if (routes.length == 0) throw new IllegalStateException("No business routes in /handlers");
        var board = of("uid", "items-http", "title", "Items · HTTP", "editable", false,
                "schemaVersion", 41, "refresh", "5s", "time", of("from","now-5m","to","now"),
                "templating", of("list", List.of(variable("datacenter", "Датацентр"), variable("pod_id", "Под"))),
                "panels", panels(routes));
        String credentials = env("GRAFANA_ADMIN_USER") + ":" + env("GRAFANA_ADMIN_PASSWORD");
        String auth = Base64.getEncoder().encodeToString(credentials.getBytes(StandardCharsets.UTF_8));
        String result = send(HttpRequest.newBuilder(URI.create(env("GRAFANA_URL") + "/api/dashboards/db"))
                .header("Content-Type","application/json").header("Authorization","Basic " + auth)
                .POST(HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(
                        of("dashboard", board, "overwrite", true, "message", "Sync from /handlers")))));
        System.out.printf("Routes: %d, panels: %d, Grafana: %s%n", routes.length, 3 * routes.length, result);
    }
}
