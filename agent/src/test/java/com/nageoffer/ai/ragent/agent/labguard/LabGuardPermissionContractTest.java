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

import com.nageoffer.ai.ragent.agent.config.ReActAgentProvider;
import com.nageoffer.ai.ragent.agent.confirm.AgentConfirmPreviews;
import com.nageoffer.ai.ragent.agent.dto.AgentConfirmField;
import com.nageoffer.ai.ragent.agent.dto.AgentConfirmPayload;
import com.nageoffer.ai.ragent.agent.dto.AgentConfirmSettlement;
import com.nageoffer.ai.ragent.agent.dto.AgentMetaPayload;
import com.nageoffer.ai.ragent.agent.enums.AgentMessageStatus;
import com.nageoffer.ai.ragent.agent.memory.AgentMemoryLearner;
import com.nageoffer.ai.ragent.agent.service.AgentConversationService;
import com.nageoffer.ai.ragent.agent.service.handler.AgentInputGuard;
import com.nageoffer.ai.ragent.agent.service.handler.AgentRunGate;
import com.nageoffer.ai.ragent.agent.service.impl.AgentChatServiceImpl;
import com.nageoffer.ai.ragent.agent.tool.AgentToolCatalog.ResolvedCatalog;
import com.nageoffer.ai.ragent.agent.tool.AgentToolExecutionFacts;
import com.nageoffer.ai.ragent.agent.trace.AgentTraceContextKeys;
import com.nageoffer.ai.ragent.framework.context.LoginUser;
import com.nageoffer.ai.ragent.framework.context.UserContext;
import com.nageoffer.ai.ragent.framework.web.StreamTaskManager;
import io.agentscope.core.agent.Agent;
import io.agentscope.core.agent.RuntimeContext;
import io.agentscope.core.event.AgentEvent;
import io.agentscope.core.event.RequireUserConfirmEvent;
import io.agentscope.core.message.ToolCallState;
import io.agentscope.core.message.ToolResultState;
import io.agentscope.core.message.UserMessage;
import io.agentscope.core.middleware.AgentInput;
import io.agentscope.core.middleware.MiddlewareBase;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import reactor.core.publisher.Flux;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static com.nageoffer.ai.ragent.agent.labguard.ProbeRig.*;
import static com.nageoffer.ai.ragent.agent.labguard.ProbeTools.INPUT;
import static com.nageoffer.ai.ragent.agent.labguard.ProbeTools.Remote;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@Timeout(30)
class LabGuardPermissionContractTest {

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void chatServiceResumesTheOriginalQuestionWithFreshTaskAndExactlyOneDecision(boolean approved) throws Exception {
        try (var log = new Journal(approved ? "A-approve" : "A-reject")) {
            // 服务端要求审批，即便协议明确给出只读提示，也不能跳过。
            var remote = new Remote(log, true, true);
            var model = new Script(log, call("c-review", Remote.NAME, INPUT));
            var storage = new MemoryMapper();
            List<RuntimeContext> segments = new CopyOnWriteArrayList<>();
            var observer = new MiddlewareBase() {
                @Override
                public Flux<AgentEvent> onAgent(Agent a, RuntimeContext ctx, AgentInput input,
                                                Function<AgentInput, Flux<AgentEvent>> next) {
                    segments.add(ctx);
                    ctx.put(JOURNAL, log);
                    log.add("assemble", task(ctx), logicalTurn(ctx));
                    return next.apply(input)
                            .doOnSubscribe(ignored -> log.add("subscribe-run", task(ctx), logicalTurn(ctx)))
                            .doOnNext(e -> log.event(task(ctx), e));
                }
            };
            var tool = remote.decorated;
            assertThat(tool.getParameters()).isEqualTo(remote.original.getParameters());
            assertThat(tool.getDescription()).isEqualTo(remote.original.getDescription());
            assertThat(tool.isReadOnly()).isEqualTo(remote.original.isReadOnly()).isTrue();
            assertThat(tool.isMcp()).isEqualTo(remote.original.isMcp());
            assertThat(tool.isConcurrencySafe()).isEqualTo(remote.original.isConcurrencySafe());
            assertThat(tool.getOutputSchema()).isEqualTo(remote.original.getOutputSchema());
            try (var agent = build(builder(model, storage, tool).middleware(observer))) {
                // 工厂只返回已构建的真实 Agent。Redis、对话库、后台学习和输入审核不连接外部服务。
                var provider = mock(ReActAgentProvider.class);
                var catalog = new ResolvedCatalog("read", null, List.of(remote.binding), List.of(), List.of());
                when(provider.getAgent()).thenReturn(new ReActAgentProvider.ActiveAgent(agent, catalog));
                var messages = mock(AgentConversationService.class);
                when(messages.touchConversation("c1", "u1", "ask")).thenReturn("test");
                when(messages.addUserMessage("c1", "u1", "ask")).thenReturn("q1");
                when(messages.addAssistantMessage(eq("c1"), eq("u1"), any(), any(), any(), eq("q1"), any(), any()))
                        .thenAnswer(inv -> {
                            AgentMessageStatus status = inv.getArgument(6);
                            log.add("persist-display", "q1", status.name());
                            return status == AgentMessageStatus.AWAITING_CONFIRM ? "card" : "answer";
                        });
                var settlement = new AgentConfirmSettlement("test", "q1");
                when(messages.getPendingConfirm("c1", "u1", "card")).thenReturn(settlement);
                when(messages.settlePendingConfirm("c1", "u1", "card", approved)).thenAnswer(inv -> {
                    log.add("settle-card", "card", Boolean.toString(approved));
                    return settlement;
                });
                var manager = mock(StreamTaskManager.class);
                var gate = mock(AgentRunGate.class);
                var releases = new AtomicInteger();
                when(gate.acquire(eq("u1"), anyString(), eq("c1"))).thenAnswer(inv -> (Runnable) () -> {
                    log.add("release", inv.getArgument(1), "gate");
                    releases.incrementAndGet();
                });
                var service = new AgentChatServiceImpl(provider, messages, manager, gate,
                        mock(AgentMemoryLearner.class), mock(AgentInputGuard.class));
                var first = new ProbeWire.Emitter();
                var second = new ProbeWire.Emitter();
                UserContext.set(LoginUser.builder().userId("u1").build());
                try {
                    service.streamChat("ask", "c1", first);
                    first.await();
                    assertThat(segments).hasSize(1);
                    assertThat(first.names).endsWith("confirm", "done").doesNotContain("finish");
                    assertThat(releases.get()).isOne();
                    remote.assertPending(segments.get(0));
                    assertThat(first.data(AgentConfirmPayload.class)).singleElement().satisfies(p -> {
                        assertThat(p.messageId()).isEqualTo("card");
                        assertThat(p.calls()).singleElement().satisfies(c -> {
                            assertThat(c.getToolCallId()).isEqualTo("c-review");
                            assertThat(c.getFields()).extracting(AgentConfirmField::getValue)
                                    .containsExactly("sample", "offline");
                        });
                    });
                    assertThat(storage.payload(segments.get(0))).contains("c-review");
                    assertThat(calls(history(agent, segments.get(0)))).singleElement()
                            .satisfies(c -> assertThat(c.getState()).isEqualTo(ToolCallState.ASKING));
                    agent.clearStateCache("u1", "c1");
                    int reads = storage.reads.get();
                    service.confirmPendingTool("c1", "card", approved, second);
                    second.await();
                    assertThat(storage.reads.get()).isGreaterThan(reads);
                } finally {
                    UserContext.clear();
                }
                assertThat(segments).hasSize(2);
                var start = segments.get(0);
                var resume = segments.get(1);
                assertThat(logicalTurn(start)).isEqualTo("u1/c1/q1").isEqualTo(logicalTurn(resume));
                assertThat(task(resume)).isNotBlank().isNotEqualTo(task(start));
                assertThat(first.data(AgentMetaPayload.class)).containsExactly(new AgentMetaPayload("c1", task(start)));
                assertThat(second.data(AgentMetaPayload.class)).containsExactly(new AgentMetaPayload("c1", task(resume)));
                assertThat((String) resume.get(AgentTraceContextKeys.CONFIRM_MESSAGE_ID)).isEqualTo("card");
                assertThat(AgentToolExecutionFacts.from(start)).isNotSameAs(AgentToolExecutionFacts.from(resume));
                assertThat(second.names).endsWith("finish", "done").doesNotContain("confirm");
                assertThat(log.values("persist-display")).containsExactly("AWAITING_CONFIRM", "NORMAL");
                assertThat(log.count("REQUIRE_USER_CONFIRM", "c-review")).isOne();
                assertThat(log.count("USER_CONFIRM_RESULT", "c-review")).isOne();
                assertThat(log.values("USER_CONFIRM_RESULT"))
                        .containsExactly(task(resume) + (approved ? "/approve" : "/deny"));
                assertThat(log.values("permission")).containsExactly(task(start) + "/DEFAULT");
                assertThat(log.values("settle-card")).containsExactly(Boolean.toString(approved));
                assertThat(log.position("assemble", task(resume))).isLessThan(log.position("settle-card", "card"));
                assertThat(log.position("settle-card", "card")).isLessThan(log.position("subscribe-run", task(resume)));
                assertThat(log.position("release", task(start))).isLessThan(log.position("assemble", task(resume)));
                assertThat(releases.get()).isEqualTo(2);
                verify(manager).unregister(task(start));
                verify(manager).unregister(task(resume));
                verify(messages, times(1)).addUserMessage("c1", "u1", "ask");
                verify(messages, times(1)).settlePendingConfirm("c1", "u1", "card", approved);
                assertThat(remote.previewInputs).containsExactly(INPUT);
                assertThat(tool.permissions).containsExactly(INPUT);
                assertThat(tool.invocations).hasSize(approved ? 1 : 0);
                assertThat(remote.businessInputs).hasSize(approved ? 1 : 0);
                if (approved) {
                    assertThat(task(tool.invocations.get(0).getRuntimeContext())).isEqualTo(task(resume));
                    assertThat(remote.businessInputs).containsExactly(INPUT);
                    assertThat(remote.users).containsExactly("u1", "u1");
                    assertThat(log.position("business", Remote.NAME)).isGreaterThan(log.position("settle-card", "card"));
                }
                var finalState = history(agent, resume);
                assertThat(results(finalState)).singleElement().satisfies(r -> {
                    assertThat(r.getId()).isEqualTo("c-review");
                    assertThat(r.getState()).isEqualTo(approved ? ToolResultState.SUCCESS : ToolResultState.DENIED);
                });
                assertThat(model.turns).hasSize(2);
                var visible = results(model.turns.get(1).messages()).get(0);
                assertThat(content(visible)).contains(approved ? "accepted" : "用户在确认卡片上点了取消");
                log.add("reloaded", "c-review", outcomes(finalState));
            }
        }
    }

    @Test
    void failedMcpPreviewDeniesWithoutCardOrSideEffect() throws Exception {
        try (var log = new Journal("A-preview-failed")) {
            var remote = new Remote(log, false, false);
            remote.failPreview = true;
            var model = new Script(log, call("c-fail", Remote.NAME, INPUT));
            var ctx = context(log, "attempt");
            try (var agent = build(builder(model, new MemoryMapper(), remote.decorated))) {
                var stream = run(agent, ctx, new UserMessage("ask"));
                assertThat(stream).noneMatch(RequireUserConfirmEvent.class::isInstance);
                assertThat(remote.previewInputs).containsExactly(INPUT);
                assertThat(remote.businessInputs).isEmpty();
                assertThat(remote.decorated.invocations).isEmpty();
                assertThat(AgentConfirmPreviews.from(ctx).failed(Remote.NAME, INPUT)).isTrue();
                assertThat(results(history(agent, ctx))).singleElement()
                        .satisfies(r -> assertThat(r.getState()).isEqualTo(ToolResultState.DENIED));
                assertThat(content(results(model.turns.get(1).messages()).get(0))).contains("确认卡预览暂时不可用");
            }
        }
    }
}
