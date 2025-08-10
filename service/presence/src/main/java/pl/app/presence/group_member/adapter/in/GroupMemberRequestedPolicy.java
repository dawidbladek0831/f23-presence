package pl.app.presence.group_member.adapter.in;

import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.bson.types.ObjectId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import pl.app.presence.group_member.application.domain.model.GroupMemberEvent;
import pl.app.presence.group_member.application.port.in.GroupMemberCommand;
import pl.app.presence.group_member.application.port.in.GroupMemberService;
import reactor.core.publisher.Mono;

@Component
@RequiredArgsConstructor
class GroupMemberRequestedPolicy {
    private static final Logger logger = LoggerFactory.getLogger(GroupMemberRequestedPolicy.class);
    private final GroupMemberService service;

    private Mono<Void> handle(GroupMemberEvent.AddGroupMemberRequestedEvent event) {
        return service.add(new GroupMemberCommand.AddGroupMemberCommand(
                event.domainObjectType(), event.domainObjectId(), event.userId()
        )).then();
    }

    private Mono<Void> handle(GroupMemberEvent.RemoveGroupMemberRequestedEvent event) {
        return service.remove(new GroupMemberCommand.RemoveGroupMemberCommand(
                event.domainObjectType(), event.domainObjectId(), event.userId()
        )).then();
    }

    @Component
    @ConditionalOnProperty(value = "app.kafka.listeners.enable", matchIfMissing = true)
    @RequiredArgsConstructor
    static class EventListener {
        private final GroupMemberRequestedPolicy policy;

        @KafkaListener(
                id = "add-group-member-requested--event-listener--group--group-member-requested-policy",
                groupId = "${app.kafka.consumer.group-id}--group--group-member-requested-policy",
                topics = "${app.kafka.topic.add-group-member-requested.name}"
        )
        public void AddGroupMemberRequestedEvent(ConsumerRecord<ObjectId, GroupMemberEvent.AddGroupMemberRequestedEvent> record) {
            policy.handle(record.value()).block();
        }

        @KafkaListener(
                id = "remove-group-member-requested--event-listener--group--group-member-requested-policy",
                groupId = "${app.kafka.consumer.group-id}--group--group-member-requested-policy",
                topics = "${app.kafka.topic.remove-group-member-requested.name}"
        )
        public void RemoveGroupMemberRequestedEvent(ConsumerRecord<ObjectId, GroupMemberEvent.RemoveGroupMemberRequestedEvent> record) {
            policy.handle(record.value()).block();
        }
    }

}
