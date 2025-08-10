package pl.app.presence.group_member.adapter.out.readmodel;

import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.bson.types.ObjectId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import pl.app.presence.group_member.application.domain.model.GroupMemberEvent.GroupMemberStatusChangedEvent;
import pl.app.presence.group_member.query.model.GroupMemberStatusReadModel;
import reactor.core.publisher.Mono;

import java.util.stream.StreamSupport;

@Component
@RequiredArgsConstructor
class GroupMemberStatusReadModelSynchronizer {
    private static final Logger logger = LoggerFactory.getLogger(GroupMemberStatusReadModelSynchronizer.class);
    private final ReactiveMongoTemplate mongoTemplate;

    public Mono<Void> handle(GroupMemberStatusChangedEvent event) {
        return synchronize(event).thenReturn(event).then();
    }

    private Mono<GroupMemberStatusReadModel> synchronize(GroupMemberStatusChangedEvent event) {
        return mongoTemplate.findOne(
                        Query.query(Criteria
                                .where("domainObjectType").is(event.domainObjectType())
                                .and("domainObjectId").is(event.domainObjectId())
                                .and("userId").is(event.userId())
                        ),
                        GroupMemberStatusReadModel.class
                )
                .defaultIfEmpty(new GroupMemberStatusReadModel(event.id(), event.domainObjectType(), event.domainObjectId(), event.userId()))
                .flatMap(readModel -> {
                    readModel.handle(event);
                    return mongoTemplate.save(readModel);
                });
    }

    @Component
    @ConditionalOnProperty(value = "app.kafka.listeners.enable", matchIfMissing = true)
    @RequiredArgsConstructor
    static class EventListener {
        private final GroupMemberStatusReadModelSynchronizer policy;

        @KafkaListener(
                id = "group-member-status-changed--event-listener--group--group-member-status--read-model-synchronizer",
                groupId = "${app.kafka.consumer.group-id}--group--member-group-member-status--read-model-synchronizer",
                topics = "${app.kafka.topic.group-member-status-changed.name}",
                batch = "true",
                containerFactory = "kafkaBatchListenerContainerFactory"
        )
        public void GroupMemberStatusChangedEvent(ConsumerRecords<ObjectId, GroupMemberStatusChangedEvent> records) {
            StreamSupport.stream(records.spliterator(), true)
                    .forEach(record -> {
                        logger.trace("received event {} {}-{} key: {},value: {}", record.value().getClass().getSimpleName(), record.partition(), record.offset(), record.key(), record.value());
                        policy.handle(record.value()).block();
                    });
        }
    }

}
