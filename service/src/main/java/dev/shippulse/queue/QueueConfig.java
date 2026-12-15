package dev.shippulse.queue;

import java.util.Map;
import java.util.Optional;

import dev.shippulse.config.LocalInfrastructure.LocalServers;
import dev.shippulse.config.ShipPulseProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.SqsClientBuilder;
import software.amazon.awssdk.services.sqs.model.CreateQueueRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueAttributesRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlRequest;
import software.amazon.awssdk.services.sqs.model.QueueAttributeName;
import software.amazon.awssdk.services.sqs.model.QueueDoesNotExistException;

@Configuration(proxyBeanMethods = false)
public class QueueConfig {

    private static final Logger log = LoggerFactory.getLogger(QueueConfig.class);

    @Bean(destroyMethod = "close")
    SqsClient sqsClient(ShipPulseProperties properties, ObjectProvider<LocalServers> local) {
        SqsClientBuilder builder = SqsClient.builder().region(Region.of(properties.queue().region()));
        Optional<LocalServers> servers = Optional.ofNullable(local.getIfAvailable());
        if (servers.isPresent()) {
            builder.endpointOverride(servers.get().sqsEndpoint());
        } else if (properties.queue().endpoint() != null) {
            builder.endpointOverride(properties.queue().endpoint());
        }
        if (servers.isPresent() || properties.queue().endpoint() != null) {
            // ElasticMQ / LocalStack accept any credentials. On AWS the default chain (IAM task role) is used.
            builder.credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("local", "local")));
        }
        return builder.build();
    }

    @Bean
    QueueUrls queueUrls(SqsClient sqs, ShipPulseProperties properties) {
        ShipPulseProperties.Queue q = properties.queue();
        if (q.createIfMissing()) {
            // Local/dev convenience. On AWS the queues and redrive policy come from infrastructure code.
            String dlqUrl = sqs.createQueue(CreateQueueRequest.builder().queueName(q.deadLetterQueue()).build()).queueUrl();
            String dlqArn = sqs.getQueueAttributes(GetQueueAttributesRequest.builder()
                    .queueUrl(dlqUrl).attributeNames(QueueAttributeName.QUEUE_ARN).build())
                    .attributes().get(QueueAttributeName.QUEUE_ARN);
            String redrive = "{\"maxReceiveCount\":\"%d\",\"deadLetterTargetArn\":\"%s\"}".formatted(q.maxReceiveCount(), dlqArn);
            String url = sqs.createQueue(CreateQueueRequest.builder().queueName(q.eventsQueue())
                    .attributes(Map.of(
                            QueueAttributeName.REDRIVE_POLICY, redrive,
                            QueueAttributeName.VISIBILITY_TIMEOUT, "30"))
                    .build()).queueUrl();
            log.info("Queues ready: {} (DLQ after {} attempts: {})", url, q.maxReceiveCount(), dlqUrl);
            return new QueueUrls(url, dlqUrl);
        }
        try {
            return new QueueUrls(
                    sqs.getQueueUrl(GetQueueUrlRequest.builder().queueName(q.eventsQueue()).build()).queueUrl(),
                    sqs.getQueueUrl(GetQueueUrlRequest.builder().queueName(q.deadLetterQueue()).build()).queueUrl());
        } catch (QueueDoesNotExistException e) {
            throw new IllegalStateException("Queue %s or %s does not exist. Create them (see infra/) or set shippulse.queue.create-if-missing=true."
                    .formatted(q.eventsQueue(), q.deadLetterQueue()), e);
        }
    }

    public record QueueUrls(String events, String deadLetter) {
    }
}
