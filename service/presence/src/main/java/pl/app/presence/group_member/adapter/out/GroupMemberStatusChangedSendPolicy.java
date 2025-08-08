package pl.app.presence.group_member.adapter.out;

import lombok.Data;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.bson.types.ObjectId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import pl.app.presence.group_member.application.domain.model.GroupMember;
import pl.app.presence.group_member.application.domain.model.GroupMemberEvent;
import pl.app.presence.group_member.query.port.GroupMemberQueryService;
import reactor.core.publisher.Mono;

import java.util.List;

@Component
@RequiredArgsConstructor
class GroupMemberStatusChangedSendPolicy {
    private static final Logger logger = LoggerFactory.getLogger(GroupMemberStatusChangedSendPolicy.class);
    private final PolicyProperties policyProperties;
    private final GroupMemberQueryService queryService;

    private final IndividualMessageSendPolicy individualMessageSendPolicy;
    private final AggregatedMessageSendPolicy aggregatedMessageSendPolicy;

    private Mono<Void> handle(GroupMemberEvent.GroupMemberStatusChangedEvent event) {
        return fetchGroupMembers(event.domainObjectType(), event.domainObjectId())
                .flatMap(groupMembers -> groupMembers.size() < policyProperties.getGroupSize()
                        ? individualMessageSendPolicy.handle(event)
                        : aggregatedMessageSendPolicy.handle(event)
                );
    }

    private Mono<List<GroupMember>> fetchGroupMembers(String domainObjectType, String domainObjectId) {
        return queryService.fetchAllBy(domainObjectType, domainObjectId).collectList();
    }

    @Data
    @Component
    @ConfigurationProperties(prefix = "app.group.policy.group-member-status-changed-send-policy")
    static class PolicyProperties {
        private Integer groupSize = 33;
    }

    @Component
    @ConditionalOnProperty(value = "app.kafka.listeners.enable", matchIfMissing = true)
    @RequiredArgsConstructor
    static class EventListener {
        private static final Logger logger = LoggerFactory.getLogger(EventListener.class);
        private final GroupMemberStatusChangedSendPolicy policy;

        @KafkaListener(
                id = "group-member-status-changed--event-listener--group--group-member-status-changed-policy",
                groupId = "${app.kafka.consumer.group-id}--group--group-member-status-changed-policy",
                topics = "${app.kafka.topic.group-member-status-changed.name}"
        )
        public void GroupMemberStatusChangedEvent(ConsumerRecord<ObjectId, GroupMemberEvent.GroupMemberStatusChangedEvent> record) {
            logger.debug("received event {} {}-{} key: {},value: {}", record.value().getClass().getSimpleName(), record.partition(), record.offset(), record.key(), record.value());
            policy.handle(record.value()).block();
        }
    }

}
