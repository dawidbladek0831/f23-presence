package pl.app.presence.presence.query.adapter.in;

import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import pl.app.presence.presence.query.dto.UserPresenceDto;
import pl.app.presence.presence.query.port.UserPresenceQueryService;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping(UserPresenceQueryRestController.resourcePath)
@RequiredArgsConstructor
class UserPresenceQueryRestController {
    public static final String resourceName = "user-presences";
    public static final String resourcePath = "/api/v1/" + resourceName;
    private final UserPresenceQueryService queryService;

    @GetMapping
    Mono<ResponseEntity<Flux<UserPresenceDto>>> fetchAll(
            @RequestParam(required = false) String cursor,
            @RequestParam(required = false) Integer pageSize
    ) {
        return Mono.just(ResponseEntity.ok(queryService.fetchAll(cursor, pageSize)));
    }

    @GetMapping("/{userId}")
    Mono<ResponseEntity<Mono<UserPresenceDto>>> fetchBy(
            @PathVariable String userId
    ) {
        return Mono.just(ResponseEntity.ok(queryService.fetchBy(userId)));
    }
}
