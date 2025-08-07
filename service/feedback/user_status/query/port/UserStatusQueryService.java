package pl.app.presence.user_status.query.port;

import pl.app.presence.user_status.query.dto.UserStatusDto;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public interface UserStatusQueryService {

    Mono<UserStatusDto> fetchBy(String userId);

    Flux<UserStatusDto> fetchAll();

    Flux<UserStatusDto> fetchAll(String cursor, Integer pageSize);
}
