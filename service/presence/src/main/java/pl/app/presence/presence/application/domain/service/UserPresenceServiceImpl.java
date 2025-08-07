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

    private final PresenceChangedPolicy presenceChangedPolicy;
    private final PresenceCreationPolicy presenceCreationPolicy;

    @Override
    public Mono<UserPresence> process(UserPresenceCommand.ProcessHeartbeatCommand command) {
        return Mono.fromCallable(() ->
                repository.fetch(command.userId())
                        .flatMap(domain -> presenceChangedPolicy.process(domain, command.presence()))
                        .onErrorResume(UserPresenceException.NotFoundUserPresenceException.class, e -> presenceCreationPolicy.process(command.userId(), command.presence()))
        ).doOnSubscribe(subscription ->
                logger.debug("processing user heartbeat: {}", command.userId())
        ).flatMap(Function.identity()).doOnSuccess(domain ->
                logger.info("processed user heartbeat: {}", command.userId())
        ).doOnError(e ->
                logger.error("exception occurred while processing user heartbeat: {}, exception: {}", command.userId(), e.toString())
        );
    }

}
