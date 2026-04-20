package com.example.sgbench.runner;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/** Helpers for creating/deleting benchmark topics. */
public final class TopicAdmin {
    private static final Logger LOG = LoggerFactory.getLogger(TopicAdmin.class);
    private TopicAdmin() {}

    public static Admin newAdmin(String bootstrap) {
        Properties p = new Properties();
        p.put("bootstrap.servers", bootstrap);
        return Admin.create(p);
    }

    public static void recreateTopic(Admin admin, String topic, int partitions) {
        try {
            try {
                admin.deleteTopics(Set.of(topic)).all().get(15, TimeUnit.SECONDS);
                LOG.info("Deleted existing topic {}", topic);
                Thread.sleep(2000);
            } catch (ExecutionException ignored) {
                // topic didn't exist
            }
            admin.createTopics(Set.of(new NewTopic(topic, partitions, (short) 1)))
                    .all().get(15, TimeUnit.SECONDS);
            LOG.info("Created topic {} with {} partitions", topic, partitions);
            Thread.sleep(1000);
        } catch (Exception e) {
            throw new RuntimeException("topic admin failed for " + topic, e);
        }
    }

    public static void deleteTopic(Admin admin, String topic) {
        try { admin.deleteTopics(Set.of(topic)).all().get(10, TimeUnit.SECONDS); }
        catch (Exception ignored) {}
    }
}
