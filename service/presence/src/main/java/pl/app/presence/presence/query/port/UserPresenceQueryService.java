package pl.app.presence.presence.query.port;

import pl.app.presence.presence.query.dto.UserPresenceDto;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public interface UserPresenceQueryService {

    Mono<UserPresenceDto> fetchBy(String userId);

    Flux<UserPresenceDto> fetchAll();

    Flux<UserPresenceDto> fetchAll(String cursor, Integer pageSize);
}
