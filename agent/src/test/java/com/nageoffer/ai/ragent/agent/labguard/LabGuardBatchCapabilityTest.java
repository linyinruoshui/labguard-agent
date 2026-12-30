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

import com.nageoffer.ai.ragent.agent.dto.AgentConfirmPayload;
import io.agentscope.core.agent.Agent;
import io.agentscope.core.agent.AgentBase;
import io.agentscope.core.agent.RuntimeContext;
import io.agentscope.core.event.AgentEvent;
import io.agentscope.core.message.ToolCallState;
import io.agentscope.core.message.ToolResultBlock;
import io.agentscope.core.message.ToolResultState;
import io.agentscope.core.message.UserMessage;
import io.agentscope.core.middleware.ActingInput;
import io.agentscope.core.middleware.MiddlewareBase;
import io.agentscope.core.permission.PermissionContextState;
import io.agentscope.core.permission.PermissionDecision;
import io.agentscope.core.tool.ToolBase;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;

import static com.nageoffer.ai.ragent.agent.labguard.BatchProbe.*;
import static com.nageoffer.ai.ragent.agent.labguard.BatchProbe.Behavior.*;
import static com.nageoffer.ai.ragent.agent.labguard.ProbeRig.*;
import static com.nageoffer.ai.ragent.agent.labguard.ProbeTools.*;
import static org.assertj.core.api.Assertions.assertThat;

/** 这些断言刻画当前版本实际行为。它们不代表允许开启生产批次接管。 */
@Timeout(30)
class LabGuardBatchCapabilityTest {

    @ParameterizedTest
    @EnumSource(value = Behavior.class, mode = EnumSource.Mode.EXCLUDE, names = "HOLD")
    void observesReadReadWriteReadAtTheActualSdkBoundary(Behavior behavior) throws Exception {
        try (var log = new Journal("B-batch-" + behavior)) {
            var first = new BatchProbe(log, "R1", HOLD);
            var second = new BatchProbe(log, "R2", behavior, true);
            var write = new BatchProbe(log, "W1", HOLD);
            var last = new BatchProbe(log, "R3", OK);
            var model = new Script(log, first.request(), second.request(), write.request(), last.request());
            var ctx = context(log, "batch");
            try (var agent = build(builder(model, new MemoryMapper(), first, second, write, last))) {
                var stream = events(agent, ctx, new UserMessage("batch")).collectList().toFuture();
                try {
                    first.started.get(8, TimeUnit.SECONDS);
                    if (behavior != DENY) {
                        second.release();
                        observe(log, "read-window", second.exited);
                    }
                    first.release();
                    observe(log, "write-window", CompletableFuture.anyOf(write.started, stream));
                } finally {
                    first.release();
                    second.release();
                    write.release();
                }
                stream.get(8, TimeUnit.SECONDS);
                var state = history(agent, ctx);
                snapshot(log, "after", state);
                assertThat(log.values("model-batch")).containsExactly("R1,R2,W1,R3");
                assertThat(log.values("onActing")).containsExactly("R1,R2,W1,R3");
                assertThat(log.position("onActing", "batch")).isLessThan(log.position("permission", "R1"));
                for (var id : List.of("R1", "R2", "W1", "R3")) {
                    assertThat(log.count("permission", id)).as("permission %s", id).isOne();
                    int expected = behavior == DENY && id.equals("R2") ? 0 : 1;
                    assertThat(log.count("subscribe", id)).as("subscribe %s", id).isEqualTo(expected);
                    assertThat(log.count("start", id)).isEqualTo(expected);
                    assertThat(log.count("exit", id)).isEqualTo(expected);
                    assertThat(log.count("TOOL_RESULT_END", id)).isOne();
                }
                // SDK 在工具实际订阅前即发出全批 START，不能拿该事件作并发或写入的证据。
                assertThat(log.position("TOOL_RESULT_START", "W1")).isLessThan(log.position("start", "R1"));
                assertThat(log.position("exit", "R1")).isLessThan(log.position("start", "W1"));
                assertThat(log.position("exit", "W1")).isLessThan(log.position("start", "R3"));
                if (behavior != DENY) {
                    assertThat(log.position("start", "R1")).isLessThan(log.position("exit", "R2"));
                    assertThat(log.position("exit", "R2")).isLessThan(log.position("exit", "R1"));
                    assertThat(log.position("TOOL_RESULT_END", "R1")).isLessThan(log.position("TOOL_RESULT_END", "R2"));
                } else {
                    assertThat(log.position("TOOL_RESULT_END", "R2")).isLessThan(log.position("start", "R1"));
                }
                assertThat(log.count("timeout", "R2")).isEqualTo(behavior == TIMEOUT ? 1 : 0);
                // 反例：即使 R2 拒绝、报错、超时或返回 INTERRUPTED，后续写仍会发生。
                assertThat(write.writes.get()).isOne();
                var r2 = switch (behavior) {
                    case OK -> "SUCCESS";
                    case TIMEOUT, ERROR -> "ERROR";
                    case INTERRUPTED -> "INTERRUPTED";
                    case DENY -> "DENIED";
                    default -> throw new AssertionError("not a terminal fixture");
                };
                var expectedOrder = behavior == DENY ? "R2=DENIED,R1=SUCCESS" : "R1=SUCCESS,R2=" + r2;
                assertThat(outcomes(state)).isEqualTo(expectedOrder + ",W1=SUCCESS,R3=SUCCESS");
                assertPairs(state, "R1", "R2", "W1", "R3");
                assertThat(model.turns).hasSize(2);
                assertPairs(model.turns.get(1).messages(), "R1", "R2", "W1", "R3");
                assertThat(outcomes(model.turns.get(1).messages())).isEqualTo(outcomes(state));
            }
        }
    }

    // 只在独立的测试控制线程上观察。时限一到无条件放行，不以等待时长推断先后。
    private static void observe(Journal log, String stage, CompletableFuture<?> signal) throws Exception {
        try {
            signal.get(1, TimeUnit.SECONDS);
            log.add("observation", stage, "signalled");
        } catch (TimeoutException deadline) {
            log.add("observation", stage, "window-closed");
        }
    }

    @ParameterizedTest
    @CsvSource({"true,true,true", "false,false,true", ",false,true", "true,true,false",
            "false,false,false", ",false,false"})
    void mixedReadAndExclusiveKeepTheOriginalApproval(Boolean hint, boolean configured, boolean approved) throws Exception {
        try (var log = new Journal("B-mixed-" + hint + "-" + approved)) {
            var remote = new Remote(log, hint, configured);
            var read = new BatchProbe(log, "R1", OK);
            var model = new Script(log, read.request(), call("X", Remote.NAME, INPUT));
            var start = context(log, "start");
            var resume = context(log, "resume");
            var wire = new ProbeWire(start);
            try (var agent = build(builder(model, new MemoryMapper(), read, remote.decorated))) {
                events(agent, start, new UserMessage("mixed"))
                        .doOnNext(wire.bridge::onEvent).doOnComplete(wire.bridge::onComplete).blockLast(LIMIT);
                wire.out.await();
                var initial = history(agent, start);
                snapshot(log, "waiting", initial);
                remote.assertPending(start);
                assertThat(log.count("start", "R1")).isZero();
                assertThat(results(initial)).isEmpty();
                assertThat(calls(initial)).extracting(c -> c.getState())
                        .containsExactly(ToolCallState.ALLOWED, ToolCallState.ASKING);
                assertThat(wire.out.data(AgentConfirmPayload.class)).singleElement()
                        .satisfies(card -> assertThat(card.calls()).singleElement()
                                .satisfies(c -> assertThat(c.getToolCallId()).isEqualTo("X")));
                log.add("card", "X", "one");
                assertThat(calls(initial)).filteredOn(c -> c.getState() == ToolCallState.ASKING)
                        .singleElement().satisfies(c -> assertThat(c.getId()).isEqualTo("X"));
                agent.clearStateCache("u1", "c1");
                log.add("user", "X", approved ? "approve" : "deny");
                run(agent, resume, decision(agent, resume, approved));
                var state = history(agent, resume);
                snapshot(log, "after", state);
                assertThat(log.values("model-batch")).containsExactly("R1,X");
                assertThat(log.values("onActing")).containsExactly("R1,X", approved ? "R1,X" : "R1");
                assertThat(log.count("permission", "R1")).isOne();
                assertThat(log.count("subscribe", "R1")).isOne();
                assertThat(log.position("user", "X")).isLessThan(log.position("start", "R1"));
                assertThat(log.position("preview", Remote.NAME)).isLessThan(log.position("card", "X"));
                assertThat(log.position("onActing", "start")).isLessThan(log.position("preview", Remote.NAME));
                assertThat(log.count("REQUIRE_USER_CONFIRM", "X")).isOne();
                assertThat(log.count("preview", Remote.NAME)).isOne();
                assertThat(log.count("start", "R1")).isOne();
                assertThat(remote.decorated.permissions).containsExactly(INPUT);
                assertThat(remote.businessInputs).hasSize(approved ? 1 : 0);
                assertThat(remote.decorated.invocations).hasSize(approved ? 1 : 0);
                if (approved) {
                    assertThat(log.position("user", "X")).isLessThan(log.position("business", Remote.NAME));
                }
                assertPairs(state, "R1", "X");
                assertThat(results(state)).filteredOn(r -> r.getId().equals("X"))
                        .extracting(ToolResultBlock::getState)
                        .containsExactly(approved ? ToolResultState.SUCCESS : ToolResultState.DENIED);
                assertThat(model.turns).hasSize(2);
                assertPairs(model.turns.get(1).messages(), "R1", "X");
                assertThat(outcomes(model.turns.get(1).messages())).isEqualTo(outcomes(state))
                        .isEqualTo(approved ? "R1=SUCCESS,X=SUCCESS" : "X=DENIED,R1=SUCCESS");
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void distinguishesSdkInterruptAndDownstreamCancellationFromBackendExit(boolean downstream) throws Exception {
        try (var log = new Journal(downstream ? "B-dispose" : "B-interrupt")) {
            var first = new BatchProbe(log, "R1", HOLD);
            var second = new BatchProbe(log, "R2", HOLD);
            var write = new BatchProbe(log, "W1", OK);
            var last = new BatchProbe(log, "R3", OK);
            var model = new Script(log, first.request(), second.request(), write.request(), last.request());
            var ctx = context(log, "batch");
            var storage = new MemoryMapper();
            try (var agent = build(builder(model, storage, first, second, write, last))) {
                var stream = events(agent, ctx, new UserMessage("batch")).collectList().toFuture();
                try {
                    CompletableFuture.allOf(first.started, second.started).get(8, TimeUnit.SECONDS);
                    log.add("control", "batch", downstream ? "cancel" : "interrupt");
                    if (downstream) {
                        assertThat(stream.cancel(true)).isTrue();
                    } else {
                        agent.interrupt(ctx.getUserId(), ctx.getSessionId());
                    }
                    log.add("controller-returned", "batch", "before-io-exit");
                    assertThat(first.exited).isNotDone();
                    assertThat(second.exited).isNotDone();
                    assertThat(write.writes.get()).isZero();
                    second.release();
                } finally {
                    first.release();
                    second.release();
                }
                if (!downstream) {
                    stream.get(8, TimeUnit.SECONDS);
                }
                snapshot(log, "stopped", history(agent, ctx));
                agent.saveAgentState(ctx.getUserId(), ctx.getSessionId());
                agent.clearStateCache(ctx.getUserId(), ctx.getSessionId());
                var reloaded = history(agent, ctx);
                snapshot(log, "reloaded", reloaded);
                assertThat(ids(calls(reloaded))).isEqualTo("R1,R2,W1,R3");
                assertThat(results(reloaded)).hasSize(downstream ? 0 : 4);
                assertThat(model.turns).hasSize(1);
                assertThat(storage.writes.get()).isPositive();
            }
            var next = new Script(log, turn -> stop());
            var again = context(log, "later");
            try (var restored = build(builder(next, storage, first, second, write, last))) {
                run(restored, again, new UserMessage("new request"));
                var state = history(restored, again);
                snapshot(log, "recovered", state);
                assertThat(next.turns).hasSize(1);
                assertPairs(state, "R1", "R2", "W1", "R3");
                assertPairs(next.turns.get(0).messages(), "R1", "R2", "W1", "R3");
                for (String id : List.of("R1", "R2")) {
                    assertThat(log.count("subscribe", id)).isOne();
                    assertThat(log.position("controller-returned", "batch")).isLessThan(log.position("exit", id));
                }
                for (String id : List.of("R1", "R2")) {
                    assertThat(log.count("io-cancel", id)).isEqualTo(downstream ? 1 : 0);
                    assertThat(log.count("exit", id)).isOne();
                }
                assertThat(write.writes.get()).isEqualTo(downstream ? 0 : 1);
                assertThat(log.count("start", "R3")).isEqualTo(downstream ? 0 : 1);
                if (!downstream) {
                    assertThat(log.position("control", "batch")).isLessThan(log.position("write", "W1"));
                }
                assertThat(results(state)).extracting(ToolResultBlock::getState)
                        .containsOnly(downstream ? ToolResultState.ERROR : ToolResultState.SUCCESS);
                assertThat(outcomes(next.turns.get(0).messages())).isEqualTo(outcomes(state));
            }
        }
    }

    @Test
    void explicitReadOnlyWithNoServerApprovalIsTheNonExclusiveControl() throws Exception {
        try (var log = new Journal("B-readonly-control")) {
            var read = new BatchProbe(log, "R1", OK);
            var remote = new Remote(log, true, false);
            var model = new Script(log, read.request(), call("X", Remote.NAME, INPUT));
            var ctx = context(log, "start");
            try (var agent = build(builder(model, new MemoryMapper(), read, remote.decorated))) {
                run(agent, ctx, new UserMessage("control"));
                var state = history(agent, ctx);
                snapshot(log, "control", state);
                assertThat(remote.binding.needsConfirm()).isFalse();
                assertThat(remote.previewInputs).isEmpty();
                assertThat(log.count("REQUIRE_USER_CONFIRM", "X")).isZero();
                assertThat(remote.decorated.permissions).containsExactly(INPUT);
                assertThat(remote.businessInputs).containsExactly(INPUT);
                assertPairs(state, "R1", "X");
            }
        }
    }

    @Test
    void cancellationAfterTheWriteStartsLeavesItsOutcomeUnknownEvenWhenRecoveryPairsIds() throws Exception {
        try (var log = new Journal("B-cancel-write")) {
            var first = new BatchProbe(log, "R1", OK);
            var second = new BatchProbe(log, "R2", OK);
            var write = new BatchProbe(log, "W1", HOLD);
            var last = new BatchProbe(log, "R3", OK);
            var model = new Script(log, first.request(), second.request(), write.request(), last.request());
            var ctx = context(log, "write");
            var storage = new MemoryMapper();
            try (var agent = build(builder(model, storage, first, second, write, last))) {
                var stream = events(agent, ctx, new UserMessage("batch")).collectList().toFuture();
                try {
                    write.started.get(8, TimeUnit.SECONDS);
                    log.add("control", "write", "cancel-after-side-effect");
                    assertThat(stream.cancel(true)).isTrue();
                    assertThat(write.writes.get()).isOne();
                    assertThat(write.exited).isNotDone();
                    agent.saveAgentState(ctx.getUserId(), ctx.getSessionId());
                    agent.clearStateCache(ctx.getUserId(), ctx.getSessionId());
                    snapshot(log, "reloaded", history(agent, ctx));
                } finally {
                    write.release();
                }
            }
            var next = new Script(log, turn -> stop());
            var later = context(log, "later");
            try (var restored = build(builder(next, storage, first, second, write, last))) {
                run(restored, later, new UserMessage("new request"));
                var state = history(restored, later);
                snapshot(log, "recovered", state);
                assertPairs(state, "R1", "R2", "W1", "R3");
                assertPairs(next.turns.get(0).messages(), "R1", "R2", "W1", "R3");
                assertThat(log.position("write", "W1")).isLessThan(log.position("control", "write"));
                assertThat(log.position("io-cancel", "W1")).isLessThan(log.position("exit", "W1"));
                assertThat(write.writes.get()).isOne();
                for (var id : List.of("R1", "R2", "W1")) {
                    assertThat(log.count("subscribe", id)).isOne();
                    assertThat(log.count("exit", id)).isOne();
                }
                assertThat(log.count("subscribe", "R3")).isZero();
                assertThat(results(state)).filteredOn(r -> r.getId().equals("W1"))
                        .extracting(ToolResultBlock::getState).containsExactly(ToolResultState.ERROR);
            }
        }
    }

    @Test
    void actingCanRefuseAnEntireKnownMixedBatchBeforePreviewViaStricterChecks() throws Exception {
        try (var log = new Journal("B-preflight")) {
            var read = new BatchProbe(log, "R1", OK);
            var remote = new Remote(log, null, false);
            var model = new Script(log, read.request(), call("X", Remote.NAME, INPUT));
            var start = context(log, "gate");
            var gate = new MiddlewareBase() {
                @Override
                public Flux<AgentEvent> onActing(Agent agent, RuntimeContext ctx, ActingInput input,
                                                 Function<ActingInput, Flux<AgentEvent>> next) {
                    var batch = input.toolCalls();
                    if (batch.size() > 1 && remote.binding.needsConfirm()
                            && batch.stream().anyMatch(c -> c.getName().equals(Remote.NAME))) {
                        log.add("refuse-mixed", task(ctx), ids(batch));
                        ctx.put(REFUSE, true);
                    }
                    return next.apply(input);
                }
            };
            var builder = builder(model, new MemoryMapper(), guarded(read, log), guarded(remote.decorated, log));
            try (var agent = build(builder.middleware(gate))) {
                run(agent, start, new UserMessage("mixed"));
                var state = history(agent, start);
                snapshot(log, "blocked", state);
                assertThat(log.values("refuse-mixed")).containsExactly("R1,X");
                assertThat(log.values("onActing")).containsExactly("R1,X");
                for (var name : List.of(read.getName(), Remote.NAME)) {
                    assertThat(log.position("refuse-mixed", "gate")).isLessThan(log.position("gate-deny", name));
                    assertThat(log.count("gate-deny", name)).isOne();
                }
                assertThat(log.count("start", "R1")).isZero();
                assertThat(log.values("REQUIRE_USER_CONFIRM")).isEmpty();
                assertThat(remote.decorated.permissions).isEmpty();
                assertThat(remote.previewInputs).isEmpty();
                assertThat(remote.businessInputs).isEmpty();
                assertPairs(state, "R1", "X");
                assertThat(outcomes(state)).isEqualTo("R1=DENIED,X=DENIED");
                assertThat(outcomes(model.turns.get(1).messages())).isEqualTo(outcomes(state));
            }
        }
    }

    private static final String REFUSE = "probe.deny.this.mixed.batch";

    // 只对本测试的已知单批施加额外拒绝。未拒绝时仍由原工具决定，不合成任何 SDK 事件。
    private static Decorator guarded(ToolBase original, Journal journal) {
        return new Decorator(original, journal) {
            @Override
            public Mono<PermissionDecision> checkPermissions(Map<String, Object> input, PermissionContextState state) {
                return Mono.deferContextual(view -> {
                    RuntimeContext ctx = view.get(AgentBase.RUNTIME_CONTEXT_KEY);
                    if (Boolean.TRUE.equals(ctx.get(REFUSE))) {
                        log.add("gate-deny", getName(), task(ctx));
                        return Mono.just(PermissionDecision.deny("no mixed batch"));
                    }
                    return super.checkPermissions(input, state);
                });
            }
        };
    }
}
