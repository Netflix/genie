/*
 *
 *  Copyright 2017 Netflix, Inc.
 *
 *     Licensed under the Apache License, Version 2.0 (the "License");
 *     you may not use this file except in compliance with the License.
 *     You may obtain a copy of the License at
 *
 *         http://www.apache.org/licenses/LICENSE-2.0
 *
 *     Unless required by applicable law or agreed to in writing, software
 *     distributed under the License is distributed on an "AS IS" BASIS,
 *     WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *     See the License for the specific language governing permissions and
 *     limitations under the License.
 *
 */
package com.netflix.genie.web.spring.autoconfigure.tasks.leader;

import com.netflix.genie.common.internal.util.GenieHostInfo;
import com.netflix.genie.web.agent.services.AgentRoutingService;
import com.netflix.genie.web.data.services.DataServices;
import com.netflix.genie.web.data.services.PersistenceService;
import com.netflix.genie.web.events.GenieEventBus;
import com.netflix.genie.web.metrics.LeaderElectionMetrics;
import com.netflix.genie.web.properties.AgentCleanupProperties;
import com.netflix.genie.web.properties.ArchiveStatusCleanupProperties;
import com.netflix.genie.web.properties.DatabaseCleanupProperties;
import com.netflix.genie.web.properties.JobsProperties;
import com.netflix.genie.web.properties.LeaderSchedulerHeartbeatProperties;
import com.netflix.genie.web.properties.LeadershipProperties;
import com.netflix.genie.web.properties.UserMetricsProperties;
import com.netflix.genie.web.properties.ZookeeperProperties;
import com.netflix.genie.web.services.ClusterLeaderService;
import com.netflix.genie.web.spring.actuators.LeaderElectionActuator;
import com.netflix.genie.web.spring.autoconfigure.tasks.TasksAutoConfiguration;
import com.netflix.genie.web.tasks.leader.AgentJobCleanupTask;
import com.netflix.genie.web.tasks.leader.ArchiveStatusCleanupTask;
import com.netflix.genie.web.tasks.leader.DatabaseCleanupTask;
import com.netflix.genie.web.tasks.leader.LeaderSchedulerHeartbeatTask;
import com.netflix.genie.web.tasks.leader.LeaderTasksCoordinator;
import com.netflix.genie.web.tasks.leader.LocalLeader;
import com.netflix.genie.web.tasks.leader.UserMetricsTask;
import com.netflix.genie.web.util.MetricsConstants;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.boot.actuate.autoconfigure.endpoint.web.WebEndpointProperties;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.integration.leader.event.OnGrantedEvent;
import org.springframework.integration.leader.event.OnRevokedEvent;
import org.springframework.integration.zookeeper.leader.LeaderInitiator;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.web.client.RestTemplate;

import java.time.Duration;
import java.util.concurrent.ScheduledFuture;

/**
 * Unit tests for the {@link LeaderAutoConfiguration} class.
 *
 * @author tgianos
 * @since 3.1.0
 */
class LeaderAutoConfigurationTest {

    private ApplicationContextRunner contextRunner =
        new ApplicationContextRunner()
            .withConfiguration(
                AutoConfigurations.of(
                    TasksAutoConfiguration.class,
                    LeaderAutoConfiguration.class
                )
            )
            .withUserConfiguration(MockBeanConfig.class);

    /**
     * All the expected default beans exist.
     */
    @Test
    void expectedBeansExist() {
        this.contextRunner.run(
            context -> {
                Assertions.assertThat(context).hasSingleBean(AgentCleanupProperties.class);
                Assertions.assertThat(context).hasSingleBean(ArchiveStatusCleanupProperties.class);
                Assertions.assertThat(context).hasSingleBean(DatabaseCleanupProperties.class);
                Assertions.assertThat(context).hasSingleBean(LeadershipProperties.class);
                Assertions.assertThat(context).hasSingleBean(UserMetricsProperties.class);
                Assertions.assertThat(context).hasSingleBean(LeaderSchedulerHeartbeatProperties.class);

                Assertions.assertThat(context).hasSingleBean(LeaderTasksCoordinator.class);
                Assertions.assertThat(context).hasSingleBean(LocalLeader.class);
                Assertions.assertThat(context).hasSingleBean(ClusterLeaderService.class);
                Assertions.assertThat(context).hasSingleBean(LeaderElectionActuator.class);
                Assertions.assertThat(context).hasSingleBean(LeaderElectionMetrics.class);
                Assertions.assertThat(context).hasSingleBean(LeaderSchedulerHeartbeatTask.class);

                // Optional beans
                Assertions.assertThat(context).doesNotHaveBean(DatabaseCleanupTask.class);
                Assertions.assertThat(context).doesNotHaveBean(UserMetricsTask.class);
                Assertions.assertThat(context).doesNotHaveBean(AgentJobCleanupTask.class);
                Assertions.assertThat(context).doesNotHaveBean(ArchiveStatusCleanupTask.class);
            }
        );
    }

    /**
     * The leader metrics carry the configured ZooKeeper path as a tag.
     */
    @Test
    void leaderMetricsUseConfiguredPathTag() {
        final String leaderPath = "/genie/test/configured-leader";
        this.contextRunner
            .withPropertyValues("genie.zookeeper.leader-path=" + leaderPath)
            .run(
                context -> {
                    final MeterRegistry registry = context.getBean(MeterRegistry.class);
                    Assertions.assertThat(
                        registry.get(LeaderElectionMetrics.LEADER_GAUGE_NAME)
                            .tag(MetricsConstants.TagKeys.LEADER_PATH, leaderPath)
                            .gauge()
                    ).isNotNull();
                    Assertions.assertThat(
                        registry.get(LeaderSchedulerHeartbeatTask.HEARTBEAT_COUNTER_NAME)
                            .tag(MetricsConstants.TagKeys.LEADER_PATH, leaderPath)
                            .counter()
                    ).isNotNull();
                }
            );
    }

    /**
     * All the expected optional beans exist.
     */
    @Test
    void optionalBeansCreated() {
        this.contextRunner
            .withPropertyValues(
                "genie.tasks.database-cleanup.enabled=true",
                "genie.tasks.user-metrics.enabled=true",
                "genie.tasks.agent-cleanup.enabled=true",
                "genie.tasks.archive-status-cleanup.enabled=true"
            )
            .run(
                context -> {
                    Assertions.assertThat(context).hasSingleBean(AgentCleanupProperties.class);
                    Assertions.assertThat(context).hasSingleBean(ArchiveStatusCleanupProperties.class);
                    Assertions.assertThat(context).hasSingleBean(DatabaseCleanupProperties.class);
                    Assertions.assertThat(context).hasSingleBean(LeadershipProperties.class);
                    Assertions.assertThat(context).hasSingleBean(UserMetricsProperties.class);

                    Assertions.assertThat(context).hasSingleBean(LeaderTasksCoordinator.class);
                    Assertions.assertThat(context).hasSingleBean(LocalLeader.class);

                    Assertions.assertThat(context).hasSingleBean(ClusterLeaderService.class);
                    Assertions.assertThat(context).hasSingleBean(LeaderElectionActuator.class);

                    // Optional beans
                    Assertions.assertThat(context).hasSingleBean(DatabaseCleanupTask.class);
                    Assertions.assertThat(context).hasSingleBean(UserMetricsTask.class);
                    Assertions.assertThat(context).hasSingleBean(AgentJobCleanupTask.class);
                    Assertions.assertThat(context).hasSingleBean(ArchiveStatusCleanupTask.class);
                }
            );
    }

    /**
     * All the expected beans exist when zookeeper is enabled.
     */
    @Test
    void expectedZookeeperBeansExist() {
        this.contextRunner
            .withUserConfiguration(ZookeeperMockConfig.class)
            .run(
                context -> {
                    Assertions.assertThat(context).hasSingleBean(AgentCleanupProperties.class);
                    Assertions.assertThat(context).hasSingleBean(DatabaseCleanupProperties.class);
                    Assertions.assertThat(context).hasSingleBean(LeadershipProperties.class);
                    Assertions.assertThat(context).hasSingleBean(UserMetricsProperties.class);
                    Assertions.assertThat(context).hasSingleBean(LeaderSchedulerHeartbeatProperties.class);

                    Assertions.assertThat(context).hasSingleBean(LeaderTasksCoordinator.class);
                    Assertions.assertThat(context).doesNotHaveBean(LocalLeader.class);

                    Assertions.assertThat(context).hasSingleBean(ClusterLeaderService.class);
                    Assertions.assertThat(context).hasSingleBean(LeaderElectionActuator.class);
                    Assertions.assertThat(context).hasSingleBean(LeaderElectionMetrics.class);
                    Assertions.assertThat(context).hasSingleBean(LeaderSchedulerHeartbeatTask.class);

                    // Optional beans
                    Assertions.assertThat(context).doesNotHaveBean(DatabaseCleanupTask.class);
                    Assertions.assertThat(context).doesNotHaveBean(UserMetricsTask.class);
                    Assertions.assertThat(context).doesNotHaveBean(AgentJobCleanupTask.class);
                }
            );
    }

    /**
     * User-provided observability beans override the defaults.
     */
    @Test
    void userObservabilityBeansOverrideDefaults() {
        this.contextRunner
            .withUserConfiguration(CustomObservabilityConfig.class)
            .run(
                context -> {
                    Assertions.assertThat(context.getBean(LeaderElectionMetrics.class))
                        .isSameAs(context.getBean("customLeaderElectionMetrics"));
                    Assertions.assertThat(context.getBean(LeaderSchedulerHeartbeatTask.class))
                        .isSameAs(context.getBean("customLeaderSchedulerHeartbeatTask"));
                }
            );
    }

    /**
     * The normal coordinator schedules and cancels the autoconfigured heartbeat task.
     */
    @Test
    void autoConfiguredHeartbeatIsScheduledByCoordinator() {
        this.contextRunner
            .withUserConfiguration(SchedulerConfig.class)
            .run(
                context -> {
                    final TaskScheduler scheduler = context.getBean("genieTaskScheduler", TaskScheduler.class);
                    final ScheduledFuture<?> future = Mockito.mock(ScheduledFuture.class);
                    Mockito.doReturn(future).when(scheduler).scheduleWithFixedDelay(
                        Mockito.any(Runnable.class),
                        Mockito.eq(Duration.ofMillis(LeaderSchedulerHeartbeatTask.HEARTBEAT_INTERVAL_MILLIS))
                    );
                    final LeaderSchedulerHeartbeatTask heartbeat = context.getBean(LeaderSchedulerHeartbeatTask.class);
                    final LeaderTasksCoordinator coordinator = context.getBean(LeaderTasksCoordinator.class);

                    coordinator.onLeaderEvent(new OnGrantedEvent(this, null, "leader"));
                    Mockito.verify(scheduler).scheduleWithFixedDelay(
                        heartbeat,
                        Duration.ofMillis(LeaderSchedulerHeartbeatTask.HEARTBEAT_INTERVAL_MILLIS)
                    );

                    coordinator.onLeaderEvent(new OnRevokedEvent(this, null, "leader"));
                    Mockito.verify(future).cancel(true);
                }
            );
    }

    static class MockBeanConfig {

        @Bean
        GenieHostInfo genieHostInfo() {
            return Mockito.mock(GenieHostInfo.class);
        }

        @Bean
        JobsProperties jobsProperties() {
            return JobsProperties.getJobsPropertiesDefaults();
        }

        @Bean
        RestTemplate genieRestTemplate() {
            return Mockito.mock(RestTemplate.class);
        }

        @Bean
        WebEndpointProperties webEndpointProperties() {
            return Mockito.mock(WebEndpointProperties.class);
        }

        @Bean
        MeterRegistry meterRegistry() {
            return new SimpleMeterRegistry();
        }

        @Bean
        GenieEventBus genieEventBus() {
            return Mockito.mock(GenieEventBus.class);
        }

        @Bean
        DataServices genieDataServices(final PersistenceService persistenceService) {
            return new DataServices(persistenceService);
        }

        @Bean
        PersistenceService geniePersistenceService() {
            return Mockito.mock(PersistenceService.class);
        }

        @Bean
        AgentRoutingService agentRoutingService() {
            return Mockito.mock(AgentRoutingService.class);
        }
    }

    /**
     * Configuration for verifying that user-provided beans override the defaults.
     */
    @Configuration
    static class CustomObservabilityConfig {

        @Bean
        LeaderElectionMetrics customLeaderElectionMetrics(
            final ClusterLeaderService clusterLeaderService,
            final MeterRegistry registry,
            final ZookeeperProperties zookeeperProperties
        ) {
            return new LeaderElectionMetrics(clusterLeaderService, registry, zookeeperProperties.getLeaderPath());
        }

        @Bean
        LeaderSchedulerHeartbeatTask customLeaderSchedulerHeartbeatTask(
            final MeterRegistry registry,
            final ZookeeperProperties zookeeperProperties
        ) {
            return new LeaderSchedulerHeartbeatTask(registry, zookeeperProperties.getLeaderPath());
        }
    }

    /**
     * Mock configuration for coordinator tests.
     */
    @Configuration
    static class SchedulerConfig {

        @Bean(name = "genieTaskScheduler")
        TaskScheduler genieTaskScheduler() {
            return Mockito.mock(TaskScheduler.class);
        }
    }

    /**
     * Mock configuration for pretending zookeeper is enabled.
     */
    @Configuration
    static class ZookeeperMockConfig {

        @Bean
        LeaderInitiator leaderInitiatorFactoryBean() {
            return Mockito.mock(LeaderInitiator.class);
        }
    }
}
