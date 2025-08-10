package pl.app.presence.user_status.application.port.in;

import pl.app.presence.user_status.application.domain.model.UserStatus;
import reactor.core.publisher.Mono;

public interface UserStatusService {
    Mono<UserStatus> upsert(UserStatusCommand.UpsertUserStatusCommand command);
}