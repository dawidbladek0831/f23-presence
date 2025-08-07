package pl.app.presence.presence.application.port.out;

import pl.app.presence.presence.application.domain.model.UserPresence;
import reactor.core.publisher.Mono;

public interface UserPresenceDomainRepository {
    Mono<UserPresence> fetch(String userId);

    Mono<UserPresence> save(UserPresence userStatus);
}
