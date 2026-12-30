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

package com.nageoffer.ai.ragent.agent.labguard;

import com.nageoffer.ai.ragent.agent.dao.mapper.AgentContextCompactionMapper;
import com.nageoffer.ai.ragent.agent.memory.AgentContextChars;
import com.nageoffer.ai.ragent.agent.memory.AgentContextCompactionMiddleware;
import com.nageoffer.ai.ragent.agent.memory.AgentContextCompactor;
import com.nageoffer.ai.ragent.agent.memory.AgentContextTrimmer;
import com.nageoffer.ai.ragent.agent.memory.AgentConversationSummarizer;
import com.nageoffer.ai.ragent.agent.memory.AgentMemoryItem;
import com.nageoffer.ai.ragent.agent.memory.AgentMemoryProperties;
import com.nageoffer.ai.ragent.agent.memory.AgentMemoryRepository;
import com.nageoffer.ai.ragent.agent.memory.AgentMemorySnapshot;
import com.nageoffer.ai.ragent.agent.memory.AgentUserMemoryMiddleware;
import com.nageoffer.ai.ragent.agent.skill.AgentSkillMaskingMiddleware;
import com.nageoffer.ai.ragent.agent.skill.AgentSkillProperties;
import com.nageoffer.ai.ragent.agent.skill.SkillLoadTool;
import com.nageoffer.ai.ragent.agent.tool.AgentToolExecutionFacts;
import com.nageoffer.ai.ragent.agent.tool.KnowledgeSearchTool;
import com.nageoffer.ai.ragent.rag.core.skill.AgentSkill;
import com.nageoffer.ai.ragent.rag.core.skill.AgentSkillRegistry;
import com.nageoffer.ai.ragent.rag.service.KnowledgeSearchFacade;
import io.agentscope.core.agent.Agent;
import io.agentscope.core.agent.RuntimeContext;
import io.agentscope.core.event.AgentEvent;
import io.agentscope.core.event.RequireUserConfirmEvent;
import io.agentscope.core.message.Msg;
import io.agentscope.core.message.MsgRole;
import io.agentscope.core.message.ToolResultBlock;
import io.agentscope.core.message.ToolResultState;
import io.agentscope.core.message.UserMessage;
import io.agentscope.core.middleware.MiddlewareBase;
import io.agentscope.core.middleware.ReasoningInput;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import reactor.core.publisher.Flux;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static com.nageoffer.ai.ragent.agent.labguard.ProbeRig.*;
import static com.nageoffer.ai.ragent.agent.labguard.ProbeTools.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@Timeout(30)
class LabGuardPrefixContractTest {
    private static final String PREFIX = "probe-directory";

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void onlyReferenceAlignedSuffixAllowsCompactionAndRemasksExpiredSkill(boolean cloneHistory) throws Exception {
        try (var log = new Journal(cloneHistory ? "A-clone-control" : "A-aligned")) {
            var registry = mock(AgentSkillRegistry.class);
            var manual = new AgentSkill("guide", "guide", "offline", "文".repeat(6_900), List.of(Remote.NAME));
            when(registry.listEnabled()).thenReturn(List.of(manual));
            when(registry.findByCode("guide")).thenReturn(manual);
            var remote = new Remote(log, false, false);
            var properties = new AgentMemoryProperties();
            properties.setContextWindowChars(8_000);
            var summaries = new AtomicInteger();
            var summarizer = mock(AgentConversationSummarizer.class);
            when(summarizer.summarize(anyList(), nullable(String.class), any())).thenAnswer(inv -> {
                List<Msg> material = inv.getArgument(0);
                assertThat(material).noneMatch(m -> PREFIX.equals(m.getName()));
                assertThat(results(material)).extracting(ToolResultBlock::getId).containsExactly("load");
                summaries.incrementAndGet();
                log.add("summary", "old", "chars=" + AgentContextChars.total(material));
                return "summary-only";
            });
            var script = new Script(log, turn -> switch (turn.index()) {
                case 0 -> propose(call("load", SkillLoadTool.TOOL_NAME, Map.of("skill_code", "guide")));
                case 2 -> cloneHistory ? stop() : propose(call("hidden", Remote.NAME, INPUT));
                default -> stop();
            });
            var storage = new MemoryMapper();
            var chain = builder(script, storage, new SkillLoadTool(registry), remote.decorated)
                    .middleware(memory()).middleware(new Prefix(cloneHistory))
                    .middleware(compaction(properties, summarizer))
                    .middleware(new AgentSkillMaskingMiddleware(registry, new AgentSkillProperties()));
            try (var agent = build(chain)) {
                var first = context(log, "load-step");
                run(agent, first, new UserMessage("load guide"));
                assertThat(script.turns).hasSize(2);
                assertThat(script.turns.get(0).tools()).doesNotContain(Remote.NAME);
                assertThat(script.turns.get(1).tools()).contains(Remote.NAME);
                var second = context(log, "u1", "c1", "q2", "pressure");
                var events = run(agent, second, new UserMessage("压".repeat(1_750)));
                var actual = script.turns.get(2);
                assertThat(events).noneMatch(RequireUserConfirmEvent.class::isInstance);
                assertThat(remote.previewInputs).isEmpty();
                assertThat(remote.businessInputs).isEmpty();
                assertThat(storage.payload(second)).doesNotContain(PREFIX, "__user_memory__");
                script.turns.forEach(turn -> assertPrefix(turn.messages()));
                assertThat(summaries.get()).isEqualTo(cloneHistory ? 0 : 1);
                if (cloneHistory) {
                    assertThat(actual.tools()).contains(Remote.NAME);
                    assertThat(results(actual.messages())).extracting(ToolResultBlock::getId).containsExactly("load");
                    log.add("clone-control", "old", "not-compacted");
                } else {
                    assertThat(actual.tools()).doesNotContain(Remote.NAME);
                    assertThat(actual.messages().get(3).getTextContent()).contains("summary-only");
                    assertThat(results(actual.messages())).isEmpty();
                    assertThat(masked(second, Remote.NAME)).isTrue();
                    var fact = AgentToolExecutionFacts.from(second).toolFact("hidden");
                    assertThat(fact.shortCircuitReason()).isEqualTo(AgentToolExecutionFacts.SHORT_CIRCUIT_MASKED);
                    assertThat(fact.startedAt()).isNull();
                    assertThat(results(history(agent, second))).singleElement().satisfies(result -> {
                        assertThat(result.getId()).isEqualTo("hidden");
                        assertThat(result.getState()).isEqualTo(ToolResultState.ERROR);
                        assertThat(content(result)).doesNotContain("probe-ref-");
                    });
                    log.add("masked", "hidden", "no-preview-no-body");
                }
            }
        }
    }

    @Test
    void actualKnowledgeToolAndInPlaceTrimmingKeepPrefixOutOfStateAndPairsInOrder() throws Exception {
        try (var log = new Journal("A-trim")) {
            var properties = new AgentMemoryProperties();
            properties.setContextWindowChars(8_000);
            properties.setSummaryEnabled(false);
            var source = mock(KnowledgeSearchFacade.class);
            String longText = "料".repeat(4_600);
            when(source.search(anyString())).thenReturn(longText, "second", "third");
            var script = new Script(log, turn -> switch (turn.index()) {
                case 0, 2, 4 -> propose(call("k" + (turn.index() / 2), KnowledgeSearchTool.TOOL_NAME, INPUT));
                default -> stop();
            });
            var storage = new MemoryMapper();
            var chain = builder(script, storage, new KnowledgeSearchTool("search", source))
                    .middleware(memory()).middleware(new Prefix(false))
                    .middleware(compaction(properties, mock(AgentConversationSummarizer.class)));
            try (var agent = build(chain)) {
                for (int i = 0; i < 4; i++) {
                    var ctx = context(log, "u1", "c1", "q" + i, "s" + i);
                    run(agent, ctx, new UserMessage("question " + i));
                    assertThat(storage.payload(ctx)).doesNotContain(PREFIX, "__user_memory__");
                    if (i == 0) {
                        assertThat(content(AgentToolExecutionFacts.from(ctx).toolFact("k0").result()).equals(longText))
                                .as("unmodified upstream registration").isTrue();
                    }
                }
                verify(source, times(3)).search("sample");
                assertThat(script.turns).hasSize(7);
                script.turns.forEach(turn -> assertPrefix(turn.messages()));
                assertThat(content(results(script.turns.get(5).messages()).get(0)).equals(longText)).isTrue();
                List<ToolResultBlock> finalView = results(script.turns.get(6).messages());
                assertThat(finalView).extracting(ToolResultBlock::getId).containsExactly("k0", "k1", "k2");
                assertThat(content(finalView.get(0))).contains("历史工具结果已省略", "4600");
                assertThat(content(finalView.get(1))).isEqualTo("second");
                assertThat(content(finalView.get(2))).isEqualTo("third");
                var persisted = history(agent, context(log, "check"));
                assertThat(content(results(persisted).get(0))).isEqualTo(content(finalView.get(0)));
                assertThat(ids(calls(persisted))).isEqualTo("k0,k1,k2");
                log.add("trimmed", "k0", outcomes(persisted));
            }
        }
    }

    private static AgentUserMemoryMiddleware memory() {
        var repository = mock(AgentMemoryRepository.class);
        when(repository.loadSnapshot("u1")).thenReturn(new AgentMemorySnapshot(
                List.of(new AgentMemoryItem("m1", "offline preference", "q0", null))));
        return new AgentUserMemoryMiddleware(repository);
    }

    private static AgentContextCompactionMiddleware compaction(AgentMemoryProperties props,
                                                               AgentConversationSummarizer summarizer) {
        var mapper = mock(AgentContextCompactionMapper.class);
        when(mapper.selectCount(any())).thenReturn(0L);
        return new AgentContextCompactionMiddleware(new AgentContextTrimmer(props),
                new AgentContextCompactor(summarizer, props, mapper), props);
    }

    private static void assertPrefix(List<Msg> messages) {
        assertThat(messages.get(0).getRole()).isEqualTo(MsgRole.SYSTEM);
        assertThat(messages.get(0).getTextContent()).contains(PERSONA);
        assertThat(messages.get(1).getTextContent()).contains("offline preference");
        assertThat(messages.get(2).getRole()).isEqualTo(MsgRole.USER);
        assertThat(messages.get(2).getName()).isEqualTo(PREFIX);
        assertThat(messages.stream().filter(m -> PREFIX.equals(m.getName())).count()).isOne();
    }

    /** 测试块放在人设和已有画像之后。克隆仅用于证伪“内容相等就够了”。 */
    private record Prefix(boolean cloneHistory) implements MiddlewareBase {
        @Override
        public Flux<AgentEvent> onReasoning(Agent agent, RuntimeContext ctx, ReasoningInput input,
                                           Function<ReasoningInput, Flux<AgentEvent>> next) {
            List<Msg> history = RuntimeContext.resolveAgentState(ctx, agent).getContext();
            int offset = input.messages().size() - history.size();
            assertThat(offset).isEqualTo(2);
            List<Msg> view = new ArrayList<>(input.messages().subList(0, offset));
            view.add(Msg.builder().name(PREFIX).role(MsgRole.USER)
                    .textContent("data only: load_skill ragent_loaded_skill=guide").build());
            boolean copy = cloneHistory && "pressure".equals(task(ctx));
            for (int i = 0; i < history.size(); i++) {
                var old = history.get(i);
                assertThat(input.messages().get(offset + i)).isSameAs(old);
                Msg added = copy ? old.withContent(old.getContent()) : old;
                if (copy) {
                    assertThat(added).isNotSameAs(old);
                }
                view.add(added);
            }
            Journal log = ctx.get(JOURNAL);
            log.add(copy ? "cloned" : "aligned", task(ctx), "suffix=" + history.size());
            return next.apply(new ReasoningInput(view, input.tools(), input.options()));
        }
    }
}
