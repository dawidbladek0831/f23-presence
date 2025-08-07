package pl.app.presence.user_status.application.port.out;

import pl.app.presence.user_status.application.domain.model.UserStatus;
import reactor.core.publisher.Mono;

public interface UserStatusDomainRepository {
    Mono<UserStatus> fetch(String userId);
}
