package pl.app.presence.group_member.adapter.in;

import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.bson.types.ObjectId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import pl.app.common.event.EventPublisher;
import pl.app.presence.group_member.application.domain.model.GroupMemberEvent;
import pl.app.presence.group_member.query.port.GroupMemberQueryService;
import pl.app.presence.presence.application.domain.model.UserPresenceEvent;
import pl.app.presence.user_status.query.port.UserStatusQueryService;
import reactor.core.publisher.Mono;

import java.util.stream.StreamSupport;

@Component
@RequiredArgsConstructor
class UserPresenceChangedPolicy {
    private static final Logger logger = LoggerFactory.getLogger(UserPresenceChangedPolicy.class);
    private final EventPublisher eventPublisher;
    private final GroupMemberQueryService queryService;
    private final UserStatusQueryService userStatusQueryService;

    private Mono<Void> handle(UserPresenceEvent.UserPresenceChangedEvent event) {
        return userStatusQueryService.fetchBy(event.userId())
                .flatMap(status -> queryService.fetchAllBy(event.userId())
                        .flatMap(domain -> eventPublisher.publish(new GroupMemberEvent.GroupMemberStatusChangedEvent(
                                        domain.getId(), domain.getDomainObjectType(), domain.getDomainObjectId(), domain.getUserId(),
                                        event.presence(), event.lastSeen(),
                                        status.getStatus(), status.getCustomMessage()
                                )).thenReturn(domain)
                        ).collectList()
                ).then();
    }

    @Component
    @ConditionalOnProperty(value = "app.kafka.listeners.enable", matchIfMissing = true)
    @RequiredArgsConstructor
    static class EventListener {
        private static final Logger logger = LoggerFactory.getLogger(EventListener.class);
        private final UserPresenceChangedPolicy userPresenceChangedPolicy;

        @KafkaListener(
                id = "user-presence-changed--event-listener--group--user-presence-changed-policy",
                groupId = "${app.kafka.consumer.group-id}--group--user-presence-changed-policy",
                topics = "${app.kafka.topic.user-presence-changed.name}",
                batch = "true",
                containerFactory = "kafkaBatchListenerContainerFactory"
        )
        public void UserPresenceChangedEvent(ConsumerRecords<ObjectId, UserPresenceEvent.UserPresenceChangedEvent> records) {
            StreamSupport.stream(records.spliterator(), true)
                    .forEach(record -> {
                        logger.trace("received event {} {}-{} key: {},value: {}", record.value().getClass().getSimpleName(), record.partition(), record.offset(), record.key(), record.value());
                        userPresenceChangedPolicy.handle(record.value()).block();
                    });
        }
    }

}
