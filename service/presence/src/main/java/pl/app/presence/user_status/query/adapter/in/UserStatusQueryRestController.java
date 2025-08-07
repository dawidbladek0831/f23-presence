package pl.app.presence.user_status.query.adapter.in;

import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import pl.app.presence.user_status.query.dto.UserStatusDto;
import pl.app.presence.user_status.query.port.UserStatusQueryService;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping(UserStatusQueryRestController.resourcePath)
@RequiredArgsConstructor
class UserStatusQueryRestController {
    public static final String resourceName = "user-statuses";
    public static final String resourcePath = "/api/v1/" + resourceName;
    private final UserStatusQueryService queryService;

    @GetMapping
    Mono<ResponseEntity<Flux<UserStatusDto>>> fetchAll(
            @RequestParam(required = false) String cursor,
            @RequestParam(required = false) Integer pageSize
    ) {
        return Mono.just(ResponseEntity.ok(queryService.fetchAll(cursor, pageSize)));
    }

    @GetMapping("/{userId}")
    Mono<ResponseEntity<Mono<UserStatusDto>>> fetchBy(
            @PathVariable String userId
    ) {
        return Mono.just(ResponseEntity.ok(queryService.fetchBy(userId)));
    }
}
