/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.nageoffer.ai.ragent.labguard;

import com.nageoffer.ai.ragent.RagentApplication;
import com.nageoffer.ai.ragent.agent.config.AgentEngineConfiguration;
import com.nageoffer.ai.ragent.agent.config.AgentProperties;
import com.nageoffer.ai.ragent.agent.dao.mapper.AgentStateMapper;
import com.nageoffer.ai.ragent.agent.memory.AgentMemoryFlusher;
import com.nageoffer.ai.ragent.agent.memory.AgentMemoryProperties;
import com.nageoffer.ai.ragent.agent.skill.AgentSkillProperties;
import com.nageoffer.ai.ragent.agent.state.PgAgentStateStore;
import com.nageoffer.ai.ragent.agent.tool.AgentMcpClients;
import com.nageoffer.ai.ragent.agent.tool.AgentToolBatchMiddleware;
import com.nageoffer.ai.ragent.agent.tool.AgentToolCatalog;
import com.nageoffer.ai.ragent.infra.config.AIModelProperties;
import com.nageoffer.ai.ragent.rag.core.intent.IntentNodeRegistry;
import com.nageoffer.ai.ragent.rag.core.skill.AgentSkillRegistry;
import com.nageoffer.ai.ragent.rag.labguard.config.LabGuardProperties;
import com.nageoffer.ai.ragent.rag.service.KnowledgeSearchFacade;
import io.agentscope.core.model.Model;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.context.ConfigurationPropertiesAutoConfiguration;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.io.ClassPathResource;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

class LabGuardConfigurationTest {

    private static final List<String> KEYS = List.of(
            "task-memory", "wiki", "fast-slow-compact", "batch-barrier", "evidence-verifier");

    // 用正常组件扫描发现配置，在同一个上下文加载上游的真实条件装配。隔离数据库及外部目录。
    @Configuration(proxyBeanMethods = false)
    @ComponentScan(basePackageClasses = LabGuardProperties.class)
    static class IsolatedScan {
    }

    private final AgentStateMapper state = mock(AgentStateMapper.class);
    private final KnowledgeSearchFacade search = mock(KnowledgeSearchFacade.class);
    private final AgentMemoryFlusher flusher = mock(AgentMemoryFlusher.class);

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(ConfigurationPropertiesAutoConfiguration.class))
            .withUserConfiguration(IsolatedScan.class, AgentEngineConfiguration.class,
                    AgentProperties.class, AIModelProperties.class, AgentToolCatalog.class,
                    AgentToolBatchMiddleware.class, AgentMemoryProperties.class, AgentSkillProperties.class,
                    AgentMcpClients.class)
            .withInitializer(ctx -> {
                var sources = ctx.getEnvironment().getPropertySources();
                sources.remove("systemEnvironment");
                sources.remove("systemProperties");
            })
            .withBean(AgentStateMapper.class, () -> state)
            .withBean(KnowledgeSearchFacade.class, () -> search)
            .withBean(AgentMemoryFlusher.class, () -> flusher)
            .withBean(IntentNodeRegistry.class, () -> mock(IntentNodeRegistry.class))
            .withBean(AgentSkillRegistry.class, () -> mock(AgentSkillRegistry.class))
            .withPropertyValues("agent.chat.provider=offline", "agent.chat.model=script",
                    "ai.providers.offline.url=https://example.invalid", "ai.providers.offline.api-key=test",
                    "ai.providers.offline.endpoints.chat=/chat");

    @Test
    void javaDefaultsAreOffWhenConfigurationIsAbsent() {
        assertThat(LabGuardProperties.class.getPackageName())
                .startsWith(RagentApplication.class.getPackageName() + ".");
        verify(runner.withPropertyValues("ragent.engine.type=agent"), true, "");
    }

    @ParameterizedTest
    @ValueSource(strings = {"agent", "workflow"})
    void explicitOffPreservesExistingEngineConditions(String mode) {
        String[] disabled = KEYS.stream().map(key -> "labguard." + key + ".enabled=false").toArray(String[]::new);
        verify(runner.withPropertyValues("ragent.engine.type=" + mode).withPropertyValues(disabled),
                mode.equals("agent"), "");
    }

    @Test
    void packagedYamlBindsExactlyFiveFalseFlagsAndSelectsAgent() throws IOException {
        verify(yamlRunner(), true, "");
    }

    @ParameterizedTest
    @ValueSource(strings = {"task-memory", "wiki", "fast-slow-compact", "batch-barrier", "evidence-verifier"})
    void singleOverrideChangesBindingOnly(String key) throws IOException {
        verify(yamlRunner().withPropertyValues("labguard." + key + ".enabled=true"), true, key);
    }

    @Test
    void overrideDoesNotActivateAgentInWorkflowMode() throws IOException {
        verify(yamlRunner().withPropertyValues("ragent.engine.type=workflow",
                "labguard.task-memory.enabled=true"), false, "task-memory");
    }

    private ApplicationContextRunner yamlRunner() throws IOException {
        Map<String, Object> values = new LinkedHashMap<>();
        for (var source : new YamlPropertySourceLoader().load("bootstrap", new ClassPathResource("application.yaml"))) {
            if (source instanceof MapPropertySource map) {
                for (String key : map.getPropertyNames()) {
                    if (key.startsWith("labguard.") || key.equals("ragent.engine.type")) {
                        values.put(key, map.getProperty(key));
                    }
                }
            }
        }
        assertThat(values).hasSize(KEYS.size() + 1).containsEntry("ragent.engine.type", "agent");
        KEYS.forEach(key -> assertThat(values).containsEntry("labguard." + key + ".enabled", false));
        // 条件 Bean 注册之前就要提供引擎属性，否则首次计算条件时会漏掉依赖。
        return runner.withPropertyValues(values.entrySet().stream()
                .map(e -> e.getKey() + "=" + e.getValue()).toArray(String[]::new));
    }

    private void verify(ApplicationContextRunner context, boolean agent, String enabled) {
        context.run(ctx -> {
            assertThat(ctx).hasNotFailed().hasSingleBean(LabGuardProperties.class);
            var flags = ctx.getBean(LabGuardProperties.class);
            var features = List.of(flags.getTaskMemory(), flags.getWiki(), flags.getFastSlowCompact(),
                    flags.getBatchBarrier(), flags.getEvidenceVerifier());
            for (int i = 0; i < KEYS.size(); i++) {
                assertThat(features.get(i).isEnabled()).as(KEYS.get(i)).isEqualTo(enabled.equals(KEYS.get(i)));
            }
            if (agent) {
                assertThat(ctx).hasSingleBean(AgentEngineConfiguration.class).hasSingleBean(Model.class)
                        .hasSingleBean(PgAgentStateStore.class).hasSingleBean(AgentToolBatchMiddleware.class)
                        .hasSingleBean(AgentToolCatalog.class).hasSingleBean(AgentMcpClients.class);
                var catalog = ctx.getBean(AgentToolCatalog.class);
                var tools = catalog.buildToolkit(catalog.resolve(Map.of(
                        "KNOWLEDGE_TOOL_DESCRIPTION", "read", "AGENT_MEMORY_TOOL_DESCRIPTION", "remember")));
                assertThat(tools.getToolNames()).containsExactlyInAnyOrder("search_knowledge", "flush_memory");
            } else {
                assertThat(ctx).doesNotHaveBean(AgentEngineConfiguration.class).doesNotHaveBean(Model.class)
                        .doesNotHaveBean(PgAgentStateStore.class).doesNotHaveBean(AgentToolBatchMiddleware.class)
                        .doesNotHaveBean(AgentToolCatalog.class).doesNotHaveBean(AgentMcpClients.class);
            }
            verifyNoInteractions(state, search, flusher);
        });
    }
}
