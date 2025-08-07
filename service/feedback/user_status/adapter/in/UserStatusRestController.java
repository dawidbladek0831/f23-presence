package pl.app.presence.user_status.adapter.in;

import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import pl.app.presence.user_status.application.port.in.UserStatusCommand;
import pl.app.presence.user_status.application.port.in.UserStatusService;
import pl.app.presence.user_status.query.dto.UserStatusDto;
import pl.app.presence.user_status.query.service.UserStatusMapper;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping(UserStatusRestController.resourcePath)
@RequiredArgsConstructor
class UserStatusRestController {
    public static final String resourceName = "user-statuses";
    public static final String resourcePath = "/api/v1/" + resourceName;
    private final UserStatusService service;
    private final UserStatusMapper mapper;

    @PutMapping
    Mono<ResponseEntity<UserStatusDto>> upsert(
            @RequestBody UserStatusCommand.UpsertUserStatusCommand command
    ) {
        return service.upsert(command)
                .map(e -> mapper.map(e, UserStatusDto.class))
                .map(e -> ResponseEntity.status(HttpStatus.OK).body(e));
    }
}
