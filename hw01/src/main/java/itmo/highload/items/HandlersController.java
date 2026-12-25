package itmo.highload.items;

import java.util.Comparator;
import java.util.List;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;

@RestController
public final class HandlersController {
    public record Route(String method, String path) {}

    private final ObjectProvider<RequestMappingHandlerMapping> mappings;

    public HandlersController(@Qualifier("requestMappingHandlerMapping")
                              ObjectProvider<RequestMappingHandlerMapping> mappings) {
        this.mappings = mappings;
    }

    @GetMapping("/handlers")
    public List<Route> handlers() {
        return mappings.getObject().getHandlerMethods().entrySet().stream()
                .filter(entry -> entry.getValue().getBeanType() != HandlersController.class)
                .filter(entry -> AnnotatedElementUtils.hasAnnotation(
                        entry.getValue().getBeanType(), RestController.class))
                .flatMap(entry -> entry.getKey().getPatternValues().stream()
                        .flatMap(path -> entry.getKey().getMethodsCondition().getMethods().stream()
                                .map(method -> new Route(method.name(), path))))
                .distinct()
                .sorted(Comparator.comparing(Route::path).thenComparing(Route::method))
                .toList();
    }
}
