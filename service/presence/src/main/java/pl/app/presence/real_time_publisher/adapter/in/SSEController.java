package pl.app.presence.real_time_publisher.adapter.in;

import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import pl.app.presence.real_time_publisher.application.port.in.EmitterManager;
import reactor.core.publisher.Flux;

@RestController
@RequestMapping(SSEController.resourcePath)
@RequiredArgsConstructor
class SSEController {
    public static final String resourceName = "event-streams";
    public static final String resourcePath = "/api/v1/" + resourceName;
    private final EmitterManager emitterManager;

    @GetMapping(path = "/{userId}", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    Flux<ServerSentEvent<Object>> streamEvents(
            @PathVariable String userId
    ) {
        return emitterManager.getFluxForUser(userId)
                .startWith(ServerSentEvent.builder()
                        .data("Opened SSE chanel")
                        .build())
                .doFinally(signalType -> emitterManager.removeUser(userId));
    }
}
