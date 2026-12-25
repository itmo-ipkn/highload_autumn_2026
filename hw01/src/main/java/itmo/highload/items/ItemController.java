package itmo.highload.items;

import java.net.URI;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/items")
public class ItemController {
    public record Input(String name) {}
    public record Item(long id, String name) {}

    private final AtomicLong ids = new AtomicLong();
    private final ConcurrentHashMap<Long, Item> items = new ConcurrentHashMap<>();

    @PostMapping
    public ResponseEntity<Item> create(@RequestBody Input input) {
        if (input.name() == null || input.name().isBlank()) {
            return ResponseEntity.badRequest().build();
        }
        var item = new Item(ids.incrementAndGet(), input.name());
        items.put(item.id(), item);
        return ResponseEntity.created(URI.create("/items/" + item.id())).body(item);
    }

    @GetMapping("/{id}")
    public ResponseEntity<Item> get(@PathVariable long id) {
        return ResponseEntity.ofNullable(items.get(id));
    }

    @PutMapping("/{id}")
    public ResponseEntity<Item> update(@PathVariable long id, @RequestBody Input input) {
        if (input.name() == null || input.name().isBlank()) {
            return ResponseEntity.badRequest().build();
        }
        var updated = items.computeIfPresent(id, (key, old) -> new Item(key, input.name()));
        return ResponseEntity.ofNullable(updated);
    }
}
