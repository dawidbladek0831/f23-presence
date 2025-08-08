package pl.app.presence.user_status.application.domain.service;

import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.stereotype.Component;
import pl.app.common.event.EventPublisher;
import pl.app.presence.user_status.application.domain.model.StatusManager;
import pl.app.presence.user_status.application.domain.model.UserStatus;
import pl.app.presence.user_status.application.domain.model.UserStatusEvent;
import pl.app.presence.user_status.application.domain.model.UserStatusException;
import pl.app.presence.user_status.application.port.in.UserStatusCommand;
import pl.app.presence.user_status.application.port.in.UserStatusService;
import pl.app.presence.user_status.application.port.out.UserStatusDomainRepository;
import reactor.core.publisher.Mono;

import java.util.function.Function;

@Component
@RequiredArgsConstructor
class UserStatusServiceImpl implements UserStatusService {
    private static final Logger logger = LoggerFactory.getLogger(UserStatusServiceImpl.class);

    private final ReactiveMongoTemplate mongoTemplate;
    private final EventPublisher eventPublisher;
    private final UserStatusDomainRepository repository;

    @Override
    public Mono<UserStatus> upsert(UserStatusCommand.UpsertUserStatusCommand command) {
        return Mono.fromCallable(() ->
                repository.fetch(command.userId())
                        .onErrorResume(UserStatusException.NotFoundUserStatusException.class, e -> Mono.just(
                                new UserStatus(command.userId(), StatusManager.getInstance(command.status()), command.customMessage())
                        ))
                        .flatMap(domain -> {
                            domain.setType(StatusManager.getInstance(command.status()));
                            domain.setCustomMessage(command.customMessage());
                            return mongoTemplate.save(domain)
                                    .then(eventPublisher.publish(new UserStatusEvent.UserStatusChangedEvent(domain.getId(), domain.getUserId(), StatusManager.getInstance(domain.getType()), domain.getCustomMessage())))
                                    .thenReturn(domain);
                        })
        ).doOnSubscribe(subscription ->
                logger.debug("upsert user status: {}", command.userId())
        ).flatMap(Function.identity()).doOnSuccess(domain ->
                logger.debug("upserting user status: {}", command.userId())
        ).doOnError(e ->
                logger.error("exception occurred while upserting user status: {}, exception: {}", command.userId(), e.toString())
        );
    }
}
