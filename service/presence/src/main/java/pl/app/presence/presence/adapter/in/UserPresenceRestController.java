package pl.app.presence.presence.adapter.in;

import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import pl.app.presence.presence.application.port.in.UserPresenceCommand;
import pl.app.presence.presence.application.port.in.UserPresenceService;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping(UserPresenceRestController.resourcePath)
@RequiredArgsConstructor
class UserPresenceRestController {
    public static final String resourceName = "heartbeats";
    public static final String resourcePath = "/api/v1/" + resourceName;
    private final UserPresenceService service;

    @PutMapping
    Mono<ResponseEntity<Void>> process(
            @RequestBody UserPresenceCommand.ProcessHeartbeatCommand command
    ) {
        return service.upsert(new UserPresenceCommand.UpsertPresenceCommand(command.userId(), command.presence()))
                .map(e -> ResponseEntity.noContent().build());
    }
}
