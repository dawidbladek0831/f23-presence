package pl.app.presence.presence.application.domain.service;

import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import pl.app.presence.presence.application.domain.model.UserPresence;
import pl.app.presence.presence.application.domain.model.UserPresenceException;
import pl.app.presence.presence.application.port.in.UserPresenceCommand;
import pl.app.presence.presence.application.port.in.UserPresenceService;
import pl.app.presence.presence.application.port.out.UserPresenceDomainRepository;
import reactor.core.publisher.Mono;

import java.util.function.Function;

@Component
@RequiredArgsConstructor
class UserPresenceServiceImpl implements UserPresenceService {
    private static final Logger logger = LoggerFactory.getLogger(UserPresenceServiceImpl.class);
    private final UserPresenceDomainRepository repository;

    private final PresenceCreationPolicy presenceCreationPolicy;
    private final PresenceChangeDelayPolicy presenceChangeDelayPolicy;

    @Override
    public Mono<UserPresence> upsert(UserPresenceCommand.UpsertPresenceCommand command) {
        return Mono.fromCallable(() ->
                repository.fetch(command.userId())
                        .flatMap(domain -> {
                            domain.updateLastSeen();
                            return repository.save(domain);
                        })
                        .flatMap(domain -> presenceChangeDelayPolicy.process(domain, command.presence()))
                        .onErrorResume(UserPresenceException.NotFoundUserPresenceException.class, e -> presenceCreationPolicy.process(command.userId(), command.presence()))
        ).doOnSubscribe(subscription ->
                logger.trace("upserting user presence: {}", command.userId())
        ).flatMap(Function.identity()).doOnSuccess(domain ->
                logger.debug("upserted user presence: {}", command.userId())
        ).doOnError(e ->
                logger.error("exception occurred while upserting user presence: {}, exception: {}", command.userId(), e.toString())
        );
    }
}
