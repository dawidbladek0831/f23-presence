package pl.app.presence.config;

import lombok.Data;
import lombok.Getter;
import lombok.Setter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.PropertySource;
import org.springframework.stereotype.Component;
import pl.app.presence.group_member.application.domain.model.GroupMemberEvent;
import pl.app.presence.presence.application.domain.model.UserPresenceEvent;
import pl.app.presence.user_status.application.domain.model.UserStatusEvent;

import java.text.MessageFormat;
import java.util.List;

@Component
@Data
@ConfigurationProperties(prefix = "app.kafka.topic")
@PropertySource("classpath:kafka.properties")
class KafkaTopicProperties {
    private static final Logger logger = LoggerFactory.getLogger(KafkaTopicProperties.class);
    private Topic userStatusChanged;
    private Topic userPresenceChanged;

    private Topic groupMemberAdded;
    private Topic groupMemberRemoved;
    private Topic groupMemberStatusChanged;
    private Topic addGroupMemberRequested;
    private Topic removeGroupMemberRequested;

    public List<Topic> getAllTopics() {
        return List.of(
                userStatusChanged,

                userPresenceChanged,

                groupMemberAdded,
                groupMemberRemoved,
                groupMemberStatusChanged,
                addGroupMemberRequested,
                removeGroupMemberRequested
        );
    }

    public List<String> getAllTopicNames() {
        return getAllTopics().stream()
                .map(Topic::getTopicNames)
                .flatMap(List::stream)
                .toList();
    }

    public Topic getTopic(Object event) {
        return switch (event) {
            case UserStatusEvent.UserStatusChangedEvent e -> userStatusChanged;

            case UserPresenceEvent.UserPresenceChangedEvent e -> userPresenceChanged;

            case GroupMemberEvent.GroupMemberAddedEvent e -> groupMemberAdded;
            case GroupMemberEvent.GroupMemberRemovedEvent e -> groupMemberRemoved;
            case GroupMemberEvent.GroupMemberStatusChangedEvent e -> groupMemberStatusChanged;
            case GroupMemberEvent.AddGroupMemberRequestedEvent e -> addGroupMemberRequested;
            case GroupMemberEvent.RemoveGroupMemberRequestedEvent e -> removeGroupMemberRequested;

            default -> {
                logger.error("event {} is not configured in properties", event.getClass().getSimpleName());
                throw new RuntimeException(
                        MessageFormat.format("event {0} is not configured in properties", event.getClass().getSimpleName())
                );
            }
        };
    }

    @Setter
    @Getter
    public static class Topic {
        private String name;
        private Integer partitions;
        private String dtlSuffix;

        public Topic() {
            this.name = "NAME_NOT_CONFIGURED";
            this.partitions = 1;
            this.dtlSuffix = ".DTL";
        }

        public List<String> getTopicNames() {
            return List.of(name, getDtlTopicName());
        }

        public String getDtlTopicName() {
            return name + dtlSuffix;
        }
    }
}
