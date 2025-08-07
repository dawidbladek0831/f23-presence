package pl.app.presence.status.query.service;

import lombok.RequiredArgsConstructor;
import org.bson.types.ObjectId;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.stereotype.Component;
import pl.app.presence.presence.query.dto.UserPresenceDto;
import pl.app.presence.presence.query.port.UserPresenceQueryService;
import pl.app.presence.status.query.dto.StatusDto;
import pl.app.presence.status.query.port.StatusQueryService;
import pl.app.presence.user_status.application.domain.model.Status;
import pl.app.presence.user_status.application.domain.model.StatusManager;
import pl.app.presence.user_status.application.domain.model.UserStatus;
import pl.app.presence.user_status.query.dto.UserStatusDto;
import pl.app.presence.user_status.query.port.UserStatusQueryService;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.Objects;

@Component
@RequiredArgsConstructor
class StatusQueryServiceImpl implements StatusQueryService {
    private final UserStatusQueryService userStatusQueryService;
    private final UserPresenceQueryService userPresenceQueryService;


    @Override
    public Mono<StatusDto> fetchBy(String userId) {
        return Mono.zip(
                userStatusQueryService.fetchBy(userId),
                userPresenceQueryService.fetchBy(userId)
        ).map(tuple -> {
            UserStatusDto statusDto = tuple.getT1();
            UserPresenceDto presenceDto = tuple.getT2();

            return StatusDto.builder()
                    .userId(userId)
                    .presence(presenceDto.getPresence())
                    .lastSeen(presenceDto.getLastSeen())
                    .status(statusDto.getStatus())
                    .customMessage(statusDto.getCustomMessage())
                    .build();
        });
    }

    @Override
    public Flux<StatusDto> fetchAll() {
        return Flux.combineLatest(
                userStatusQueryService.fetchAll(),
                userPresenceQueryService.fetchAll(),
                this::combineStatusAndPresence
        );
    }

    @Override
    public Flux<StatusDto> fetchAll(String cursor, Integer pageSize) {
        return Flux.combineLatest(
                userStatusQueryService.fetchAll(cursor, pageSize),
                userPresenceQueryService.fetchAll(cursor, pageSize),
                this::combineStatusAndPresence
        );
    }

    private StatusDto combineStatusAndPresence(UserStatusDto statusDto, UserPresenceDto presenceDto) {
        return StatusDto.builder()
                .userId(presenceDto.getUserId())
                .presence(presenceDto.getPresence())
                .lastSeen(presenceDto.getLastSeen())
                .status(statusDto.getStatus())
                .customMessage(statusDto.getCustomMessage())
                .build();
    }
}