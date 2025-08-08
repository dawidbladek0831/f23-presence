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
import pl.app.presence.presence.application.domain.model.UserPresenceEvent;
import reactor.core.publisher.Mono;

import java.util.function.Function;

@Component
@RequiredArgsConstructor
public class UserPresenceChangedPolicy {
    private static final Logger logger = LoggerFactory.getLogger(UserPresenceChangedPolicy.class);
    private final GroupService groupService;
    private final GroupMemberQueryService queryService;

    private Mono<Void> handle(UserPresenceEvent.UserPresenceChangedEvent event) {
        return Mono.fromCallable(() ->
                queryService.fetchAllBy(event.userId())
                        .flatMap(domain ->
                                groupService.changeStatus(new GroupCommand.ChangeGroupMemberStatusCommand(
                                        domain.getDomainObjectType(), domain.getDomainObjectId(), domain.getUserId(),
                                        event.presence(), event.lastSeen(),
                                        domain.getStatus(), domain.getCustomMessage()
                                ))
                        )
                        .collectList().then()
        ).doOnSubscribe(subscription ->
                logger.debug("UserPresenceChangedPolicy process starting")
        ).flatMap(Function.identity()).doOnSuccess(domain ->
                logger.info("UserPresenceChangedPolicy process ended ")
        ).doOnError(e ->
                logger.error("exception occurred exception: {}", e.toString())
        );
    }

    @Component
    @ConditionalOnProperty(value = "app.kafka.listeners.enable", matchIfMissing = true)
    @RequiredArgsConstructor
    static class UserPresenceChangedEventListener {
        private static final Logger logger = LoggerFactory.getLogger(UserPresenceChangedEventListener.class);
        private final UserPresenceChangedPolicy userPresenceChangedPolicy;

        @KafkaListener(
                id = "user-presence-changed--event-listener--group--user-presence-changed-policy",
                groupId = "${app.kafka.consumer.group-id}--group--user-presence-changed-policy",
                topics = "${app.kafka.topic.user-presence-changed.name}"
        )
        public void UserPresenceChangedEvent(ConsumerRecord<ObjectId, UserPresenceEvent.UserPresenceChangedEvent> record) {
            logger.debug("received event {} {}-{} key: {},value: {}", record.value().getClass().getSimpleName(), record.partition(), record.offset(), record.key(), record.value());
            userPresenceChangedPolicy.handle(record.value()).block();
        }
    }

}
