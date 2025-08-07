package pl.app.presence.group.application.domain.service;

import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import pl.app.common.event.EventPublisher;
import pl.app.presence.group.application.domain.model.GroupMember;
import pl.app.presence.group.application.domain.model.GroupMemberEvent;
import pl.app.presence.group.application.domain.model.GroupMemberException;
import pl.app.presence.group.application.port.in.GroupCommand;
import pl.app.presence.group.application.port.in.GroupService;
import pl.app.presence.group.application.port.out.GroupMemberDomainRepository;
import reactor.core.publisher.Mono;

import java.util.function.Function;

@Component
@RequiredArgsConstructor
class GroupServiceImpl implements GroupService {
    private static final Logger logger = LoggerFactory.getLogger(GroupServiceImpl.class);

    private final EventPublisher eventPublisher;
    private final GroupMemberDomainRepository repository;

    @Override
    public Mono<GroupMember> add(GroupCommand.AddGroupMemberCommand command) {
        return Mono.fromCallable(() ->
                repository.fetchByDomainObjectAndUser(command.domainObjectType(), command.domainObjectId(), command.userId())
                        .flatMap(Mono::just)
                        .onErrorResume(GroupMemberException.NotFoundGroupMemberException.class, e -> {
                            var domain = new GroupMember(command.domainObjectType(), command.domainObjectId(), command.userId());
                            return repository.save(domain)
                                    .then(eventPublisher.publish(new GroupMemberEvent.GroupMemberAddedEvent(domain.getId(), domain.getDomainObjectType(), domain.getDomainObjectId(), domain.getUserId())))
                                    .thenReturn(domain);
                        })
        ).doOnSubscribe(subscription ->
                logger.debug("adding group member: {}-{}-{}", command.domainObjectType(), command.domainObjectId(), command.userId())
        ).flatMap(Function.identity()).doOnSuccess(domain ->
                logger.info("added group member: {}-{}-{}", command.domainObjectType(), command.domainObjectId(), command.userId())
        ).doOnError(e ->
                logger.error("exception occurred while adding group member: {}-{}-{}, exception: {}", command.domainObjectType(), command.domainObjectId(), command.userId(), e.toString())
        );
    }

    @Override
    public Mono<GroupMember> remove(GroupCommand.RemoveGroupMemberCommand command) {
        return Mono.fromCallable(() ->
                repository.fetchByDomainObjectAndUser(command.domainObjectType(), command.domainObjectId(), command.userId())
                        .flatMap(domain -> {
                            return repository.remove(domain)
                                    .then(eventPublisher.publish(new GroupMemberEvent.GroupMemberRemovedEvent(domain.getId(), domain.getDomainObjectType(), domain.getDomainObjectId(), domain.getUserId())))
                                    .thenReturn(domain);
                        })
        ).doOnSubscribe(subscription ->
                logger.debug("removing group member: {}-{}-{}", command.domainObjectType(), command.domainObjectId(), command.userId())
        ).flatMap(Function.identity()).doOnSuccess(domain ->
                logger.info("removed group member: {}-{}-{}", command.domainObjectType(), command.domainObjectId(), command.userId())
        ).doOnError(e ->
                logger.error("exception occurred while removing group member: {}-{}-{}, exception: {}", command.domainObjectType(), command.domainObjectId(), command.userId(), e.toString())
        );
    }
}
