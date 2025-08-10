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
import pl.app.presence.presence.query.port.UserPresenceQueryService;
import pl.app.presence.user_status.application.domain.model.UserStatusEvent;
import reactor.core.publisher.Mono;

import java.util.stream.StreamSupport;

@Component
@RequiredArgsConstructor
class UserStatusChangedPolicy {
    private static final Logger logger = LoggerFactory.getLogger(UserStatusChangedPolicy.class);
    private final EventPublisher eventPublisher;
    private final GroupMemberQueryService queryService;
    private final UserPresenceQueryService userPresenceQueryService;

    private Mono<Void> handle(UserStatusEvent.UserStatusChangedEvent event) {
        return userPresenceQueryService.fetchBy(event.userId())
                .flatMap(presence -> queryService.fetchAllBy(event.userId())
                        .flatMap(domain -> eventPublisher.publish(new GroupMemberEvent.GroupMemberStatusChangedEvent(
                                        domain.getId(), domain.getDomainObjectType(), domain.getDomainObjectId(), domain.getUserId(),
                                        presence.getPresence(), presence.getLastSeen(),
                                        event.status(), event.customMessage()
                                )).thenReturn(domain)
                        )
                        .collectList()
                ).then();
    }

    @Component
    @ConditionalOnProperty(value = "app.kafka.listeners.enable", matchIfMissing = true)
    @RequiredArgsConstructor
    static class EventListener {
        private static final Logger logger = LoggerFactory.getLogger(EventListener.class);
        private final UserStatusChangedPolicy userPresenceChangedPolicy;

        @KafkaListener(
                id = "user-status-changed--event-listener--group--user-status-changed-policy",
                groupId = "${app.kafka.consumer.group-id}--group--user-status-changed-policy",
                topics = "${app.kafka.topic.user-status-changed.name}",
                batch = "true",
                containerFactory = "kafkaBatchListenerContainerFactory"
        )
        public void UserStatusChangedEvent(ConsumerRecords<ObjectId, UserStatusEvent.UserStatusChangedEvent> records) {
            StreamSupport.stream(records.spliterator(), true)
                    .forEach(record -> {
                        logger.trace("received event {} {}-{} key: {},value: {}", record.value().getClass().getSimpleName(), record.partition(), record.offset(), record.key(), record.value());
                        userPresenceChangedPolicy.handle(record.value()).block();
                    });
        }
    }

}
