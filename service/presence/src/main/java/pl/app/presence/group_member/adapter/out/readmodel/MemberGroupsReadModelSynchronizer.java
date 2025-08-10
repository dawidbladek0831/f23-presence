package pl.app.presence.group_member.adapter.out.readmodel;

import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.bson.types.ObjectId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import pl.app.common.event.DomainObjectEvent;
import pl.app.presence.group_member.application.domain.model.GroupMemberEvent.GroupMemberAddedEvent;
import pl.app.presence.group_member.application.domain.model.GroupMemberEvent.GroupMemberRemovedEvent;
import pl.app.presence.group_member.query.model.MemberGroupsReadModel;
import reactor.core.publisher.Mono;

@Component
@RequiredArgsConstructor
class MemberGroupsReadModelSynchronizer {
    private static final Logger logger = LoggerFactory.getLogger(MemberGroupsReadModelSynchronizer.class);

    private final ReactiveMongoTemplate mongoTemplate;

    public Mono<Void> handle(GroupMemberAddedEvent event) {
        return synchronize(event).thenReturn(event).then();
    }

    public Mono<Void> handle(GroupMemberRemovedEvent event) {
        return synchronize(event).thenReturn(event).then();
    }

    private Mono<MemberGroupsReadModel> synchronize(DomainObjectEvent event) {
        return mongoTemplate.findOne(
                        Query.query(Criteria
                                .where("userId").is(getUserId(event))
                        ),
                        MemberGroupsReadModel.class
                )
                .defaultIfEmpty(new MemberGroupsReadModel(getUserId(event)))
                .flatMap(readModel -> {
                    if (event instanceof GroupMemberAddedEvent e) {
                        readModel.handle(e);
                    } else if (event instanceof GroupMemberRemovedEvent e) {
                        readModel.handle(e);
                    }
                    return mongoTemplate.save(readModel);
                });
    }

    private String getUserId(DomainObjectEvent event) {
        if (event instanceof GroupMemberAddedEvent e) {
            return e.userId();
        } else if (event instanceof GroupMemberRemovedEvent e) {
            return e.userId();
        }
        throw new RuntimeException();
    }

    @Component
    @ConditionalOnProperty(value = "app.kafka.listeners.enable", matchIfMissing = true)
    @RequiredArgsConstructor
    static class EventListener {
        private final MemberGroupsReadModelSynchronizer policy;

        @KafkaListener(
                id = "group-member-removed--event-listener--group--member-groups-read-model-synchronizer",
                groupId = "${app.kafka.consumer.group-id}--group--member-groups-read-model-synchronizer",
                topics = "${app.kafka.topic.group-member-removed.name}"
        )
        public void GroupMemberRemovedEvent(ConsumerRecord<ObjectId, GroupMemberRemovedEvent> record) {
            logger.trace("received event {} {}-{} key: {},value: {}", record.value().getClass().getSimpleName(), record.partition(), record.offset(), record.key(), record.value());
            policy.handle(record.value()).block();
        }

        @KafkaListener(
                id = "group-member-added--event-listener--group--member-groups-read-model-synchronizer",
                groupId = "${app.kafka.consumer.group-id}--group--member-groups-read-model-synchronizer",
                topics = "${app.kafka.topic.group-member-added.name}"
        )
        public void GroupMemberAddedEvent(ConsumerRecord<ObjectId, GroupMemberAddedEvent> record) {
            logger.trace("received event {} {}-{} key: {},value: {}", record.value().getClass().getSimpleName(), record.partition(), record.offset(), record.key(), record.value());
            policy.handle(record.value()).block();
        }

    }

}
