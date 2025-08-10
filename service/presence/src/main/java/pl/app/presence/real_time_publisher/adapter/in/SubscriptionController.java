package pl.app.presence.real_time_publisher.adapter.in;

import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import pl.app.presence.real_time_publisher.application.port.in.SubscriptionCommand;
import pl.app.presence.real_time_publisher.application.port.in.SubscriptionService;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping(SubscriptionController.resourcePath)
@RequiredArgsConstructor
class SubscriptionController {
    public static final String resourceName = "subscriptions";
    public static final String resourcePath = "/api/v1/event-streams/{userId}/" + resourceName;
    private final SubscriptionService service;

    @PatchMapping
    Mono<ResponseEntity<Void>> add(
            @RequestBody SubscriptionCommand.AddSubscriptionCommand command
    ) {
        return service.add(command)
                .map(e -> ResponseEntity.status(HttpStatus.OK).body(e));
    }

    @DeleteMapping
    Mono<ResponseEntity<Void>> remove(
            @RequestBody SubscriptionCommand.RemoveSubscriptionCommand command
    ) {
        return service.remove(command)
                .map(e -> ResponseEntity.status(HttpStatus.OK).body(e));
    }
}
