package pl.app.presence.status.query.adapter;

import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import pl.app.presence.status.query.dto.StatusDto;
import pl.app.presence.status.query.port.StatusQueryService;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping(StatusQueryRestController.resourcePath)
@RequiredArgsConstructor
class StatusQueryRestController {
    public static final String resourceName = "statuses";
    public static final String resourcePath = "/api/v1/" + resourceName;
    private final StatusQueryService queryService;

    @GetMapping
    Mono<ResponseEntity<Flux<StatusDto>>> fetchAll(
            @RequestParam(required = false) String cursor,
            @RequestParam(required = false) Integer pageSize
    ) {
        return Mono.just(ResponseEntity.ok(queryService.fetchAll(cursor, pageSize)));
    }

    @GetMapping("/{userId}")
    Mono<ResponseEntity<Mono<StatusDto>>> fetchBy(
            @PathVariable String userId
    ) {
        return Mono.just(ResponseEntity.ok(queryService.fetchBy(userId)));
    }
}
