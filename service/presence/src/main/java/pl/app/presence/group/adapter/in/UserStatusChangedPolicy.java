package pl.app.presence.group.adapter.in;

import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.bson.types.ObjectId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import pl.app.presence.group.application.port.in.GroupCommand;
import pl.app.presence.group.application.port.in.GroupService;
import pl.app.presence.group.query.port.GroupMemberQueryService;
import pl.app.presence.user_status.application.domain.model.UserStatusEvent;
import reactor.core.publisher.Mono;

import java.util.function.Function;

@Component
@RequiredArgsConstructor
class UserStatusChangedPolicy {
    private static final Logger logger = LoggerFactory.getLogger(UserStatusChangedPolicy.class);
    private final GroupService groupService;
    private final GroupMemberQueryService queryService;

    private Mono<Void> handle(UserStatusEvent.UserStatusChangedEvent event) {
        return Mono.fromCallable(() ->
                queryService.fetchAllBy(event.userId())
                        .flatMap(domain ->
                                groupService.changeStatus(new GroupCommand.ChangeGroupMemberStatusCommand(
                                        domain.getDomainObjectType(), domain.getDomainObjectId(), domain.getUserId(),
                                        domain.getPresence(), domain.getLastSeen(),
                                        event.status(), event.customMessage()
                                ))
                        )
                        .collectList().then()
        ).doOnSubscribe(subscription ->
                logger.trace("UserStatusChangedPolicy process starting")
        ).flatMap(Function.identity()).doOnSuccess(domain ->
                logger.trace("UserStatusChangedPolicy process ended ")
        ).doOnError(e ->
                logger.error("exception occurred exception: {}", e.toString())
        );
    }

    @Component
    @ConditionalOnProperty(value = "app.kafka.listeners.enable", matchIfMissing = true)
    @RequiredArgsConstructor
    static class UserStatusChangedEventListener {
        private static final Logger logger = LoggerFactory.getLogger(UserStatusChangedEventListener.class);
        private final UserStatusChangedPolicy userPresenceChangedPolicy;

        @KafkaListener(
                id = "user-status-changed--event-listener--group--user-status-changed-policy",
                groupId = "${app.kafka.consumer.group-id}--group--user-status-changed-policy",
                topics = "${app.kafka.topic.user-status-changed.name}"
        )
        public void UserStatusChangedEvent(ConsumerRecord<ObjectId, UserStatusEvent.UserStatusChangedEvent> record) {
            logger.debug("received event {} {}-{} key: {},value: {}", record.value().getClass().getSimpleName(), record.partition(), record.offset(), record.key(), record.value());
            userPresenceChangedPolicy.handle(record.value()).block();
        }
    }

}
