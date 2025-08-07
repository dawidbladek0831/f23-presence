package pl.app.presence.status.query.port;

import pl.app.presence.status.query.dto.StatusDto;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public interface StatusQueryService {

    Mono<StatusDto> fetchBy(String userId);

    Flux<StatusDto> fetchAll();

    Flux<StatusDto> fetchAll(String cursor, Integer pageSize);
}
