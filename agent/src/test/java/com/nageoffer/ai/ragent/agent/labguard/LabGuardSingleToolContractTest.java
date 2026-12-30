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

import com.nageoffer.ai.ragent.agent.tool.AgentToolExecutionFacts;
import com.nageoffer.ai.ragent.agent.trace.LabGuardTraceCapture;
import com.nageoffer.ai.ragent.agent.trace.LabGuardTraceCapture.Mode;
import io.agentscope.core.ReActAgent;
import io.agentscope.core.event.AgentEndEvent;
import io.agentscope.core.event.AgentEvent;
import io.agentscope.core.event.AgentResultEvent;
import io.agentscope.core.event.ToolResultEndEvent;
import io.agentscope.core.event.ToolResultTextDeltaEvent;
import io.agentscope.core.message.Msg;
import io.agentscope.core.message.ToolResultBlock;
import io.agentscope.core.message.ToolResultState;
import io.agentscope.core.message.ToolUseBlock;
import io.agentscope.core.message.UserMessage;
import io.agentscope.core.util.JsonUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static com.nageoffer.ai.ragent.agent.labguard.LongResultProbe.*;
import static com.nageoffer.ai.ragent.agent.labguard.ProbeRig.*;
import static com.nageoffer.ai.ragent.agent.labguard.ProbeTools.INPUT;
import static org.assertj.core.api.Assertions.assertThat;

@Isolated
@Timeout(30)
class LabGuardSingleToolContractTest {

    @ParameterizedTest
    @EnumSource(Mode.class)
    void realLoopEmitsOnlySavedPointerAndReloadsAfterEviction(Mode mode) throws Exception {
        try (var log = new Journal("A-reload-" + mode);
             var capture = new LabGuardTraceCapture(mode)) {
            var storage = new MemoryMapper();
            var read = new LongResultProbe(log, Fault.NONE, false);
            var model = new Script(log, call(ID, NAME, INPUT));
            var ctx = read.runtime("first");
            String key;
            ToolResultBlock first;
            try (var agent = build(capture.install(builder(model, storage, read)))) {
                var wire = new ProbeWire(ctx);
                List<AgentEvent> stream = events(agent, ctx, new UserMessage("read"))
                        .doOnNext(wire.bridge::onEvent).doOnComplete(wire.bridge::onComplete)
                        .collectList().block(LIMIT);
                wire.out.await();
                assertThat(stream).filteredOn(AgentResultEvent.class::isInstance).hasSize(1);
                assertThat(stream).filteredOn(AgentEndEvent.class::isInstance).hasSize(1);
                assertThat(read.permissions).containsExactly(INPUT);
                assertThat(read.isReadOnly()).isTrue();
                assertThat(read.invocations).singleElement().satisfies(p -> {
                    assertThat(p.getInput()).isEqualTo(INPUT);
                    assertThat(p.getToolUseBlock().getId()).isEqualTo(ID);
                    assertThat(logicalTurn(p.getRuntimeContext())).isEqualTo(logicalTurn(ctx));
                });
                assertThat(read.backendArgument.equals(read.secret)).isTrue();
                assertThat(read.raw.getState()).isEqualTo(ToolResultState.SUCCESS);
                assertThat(read.raw.getId()).isEqualTo(ID);
                assertThat(read.raw.getName()).isEqualTo(NAME);
                assertThat(content(read.raw).length()).isGreaterThan(16_000);
                assertThat(content(read.raw).equals(read.original)).isTrue();
                assertThat(read.archive).hasSize(1);
                key = read.archive.keySet().iterator().next();
                assertThat(key).startsWith("probe-ref-").hasSizeLessThan(64);
                assertThat(log.position("saved", ID)).isLessThan(log.position("published", ID));
                assertThat(log.position("published", ID)).isLessThan(log.position("after-trace", ID));
                assertThat(log.values("after-trace")).containsExactly("same");
                var facts = AgentToolExecutionFacts.from(ctx);
                assertThat(facts.batchCount()).isOne();
                assertThat(facts.batchAt(0).members()).containsExactly(ID);
                assertThat(facts.currentBatch()).isNull();
                assertThat(facts.toolFact(ID).result()).isSameAs(read.published);
                assertThat(facts.toolFact(ID).durationMs()).isNotNull();
                assertThat(model.turns).hasSize(2);
                assertThat(model.turns.get(0).tools()).contains(NAME);
                checkPair(model.turns.get(1).messages(), key);
                checkPair(history(agent, ctx), key);
                first = results(history(agent, ctx)).get(0);

                var ends = stream.stream().filter(ToolResultEndEvent.class::isInstance)
                        .map(ToolResultEndEvent.class::cast).toList();
                assertThat(ends).singleElement().satisfies(end -> {
                    assertThat(end.getToolCallId()).isEqualTo(ID);
                    assertThat(end.getToolCallName()).isEqualTo(NAME);
                    assertThat(end.getState()).isEqualTo(ToolResultState.SUCCESS);
                });
                String deltas = stream.stream().filter(ToolResultTextDeltaEvent.class::isInstance)
                        .map(ToolResultTextDeltaEvent.class::cast)
                        .peek(d -> assertThat(d.getToolCallId()).isEqualTo(ID))
                        .map(ToolResultTextDeltaEvent::getDelta).collect(Collectors.joining());
                assertThat(deltas.equals(key)).isTrue();
                assertThat(wire.completed()).singleElement().satisfies(frame -> {
                    assertThat(frame.toolCallId()).isEqualTo(ID);
                    assertThat(frame.result()).isEqualTo(key);
                    assertThat(frame.ok()).isTrue();
                });
                assertThat(wire.out.names).endsWith("finish", "done");
                assertSafe(read, capture, wire, storage.payload(ctx), JsonUtils.getJsonCodec().toJson(model.turns));
                assertThat(storage.writes.get()).isPositive();
                assertThat(storage.payload(ctx)).contains(key, "sourceVersion", ID);
                agent.clearStateCache("u1", "c1");
            }
            int priorReads = storage.reads.get();
            var next = read.runtime("restored");
            var replay = new Script(log, turn -> stop());
            try (ReActAgent fresh = build(capture.install(builder(replay, storage, read)))) {
                List<Msg> recovered = history(fresh, next);
                assertThat(storage.reads.get()).isGreaterThan(priorReads);
                checkPair(recovered, key);
                var restored = results(recovered).get(0);
                assertThat(restored).isNotSameAs(first);
                String full = read.archive.get(restored.getMetadata().get("probeRef"));
                assertThat(full.equals(read.original)).isTrue();
                assertThat(full.contains(read.marker) && full.startsWith("开头🧭") && full.endsWith("𠀀结尾")).isTrue();
                run(fresh, next, new UserMessage("continue"));
                assertThat(replay.turns).hasSize(1);
                checkPair(replay.turns.get(0).messages(), key);
                assertSafe(read, capture, null, storage.payload(next), JsonUtils.getJsonCodec().toJson(replay.turns));
                log.add("recovered", ID, "same-bytes-new-instance");
            }
            assertThat(read.attempts.get()).isOne();
            assertThat(read.subscriptions.get()).isOne();
            checkTracing(capture, mode, key);
            log.add("tool-spans", ID, Integer.toString(capture.bodies().size()));
        }
    }

    @Test
    void outerMapIsTooLateForFirstReturnedFact() throws Exception {
        try (var log = new Journal("A-negative-control");
             var capture = new LabGuardTraceCapture(Mode.CONTENT)) {
            var unsafe = new LongResultProbe(log, Fault.NONE, true);
            var model = new Script(log, call(ID, NAME, Map.of("query", unsafe.secret)));
            var ctx = unsafe.runtime("late");
            try (var agent = build(capture.install(builder(model, new MemoryMapper(), unsafe)))) {
                run(agent, ctx, new UserMessage("read"));
                var fact = AgentToolExecutionFacts.from(ctx).toolFact(ID);
                assertThat(fact.result()).isSameAs(unsafe.raw);
                assertThat(content(fact.result()).contains(unsafe.marker)).isTrue();
                assertThat(content(results(model.turns.get(1).messages()).get(0)).length()).isLessThan(64);
                assertThat(capture.bodies()).hasSize(1);
                assertThat(capture.contains(unsafe.marker)).isTrue();
                assertThat(capture.contains(unsafe.secret)).isTrue();
                log.add("control-risk", ID, "raw-in-first-fact-and-content-trace");
            }
        }
    }

    @Test
    void lateConversionWouldExposeTheRawFactInACancelledStreamEvenWithoutTracing() throws Exception {
        try (var log = new Journal("A-late-cancel");
             var capture = new LabGuardTraceCapture(Mode.OFF)) {
            var unsafe = new LongResultProbe(log, Fault.NONE, true);
            var model = new Script(log, call(ID, NAME, INPUT));
            var ctx = unsafe.runtime("late-cancel");
            var wire = new ProbeWire(ctx);
            try (var agent = build(capture.install(builder(model, new MemoryMapper(), unsafe)))) {
                events(agent, ctx, new UserMessage("read")).doOnNext(wire.bridge::onEvent)
                        .takeUntil(ToolResultTextDeltaEvent.class::isInstance).blockLast(LIMIT);
                assertThat(log.count("stream-cancel", "late-cancel")).isOne();
                AgentToolExecutionFacts.from(ctx).markCancelled();
                wire.bridge.finishCancelledStream();
                wire.out.await();
                assertThat(capture.bodies()).isEmpty();
                assertThat(wire.completed()).hasSize(1);
                assertThat(wire.completed().get(0).result().contains(unsafe.marker)).isTrue();
                assertThat(wire.stored.get(0).getResult().contains(unsafe.marker)).isTrue();
                log.add("control-risk", ID, "late-map-exposes-raw-through-backfill");
            }
        }
    }

    @ParameterizedTest
    @EnumSource(Mode.class)
    void cancellationBeforeEndFrameBackfillsOnlyTheSanitizedFact(Mode mode) throws Exception {
        try (var log = new Journal("A-backfill-" + mode);
             var capture = new LabGuardTraceCapture(mode)) {
            var read = new LongResultProbe(log, Fault.NONE, false);
            // 记录内容时，敏感的服务端参数留在可信上下文。仅元数据时另将哨兵放进模型参数。
            Map<String, Object> input = mode == Mode.CONTENT ? INPUT : Map.of("query", read.secret);
            var model = new Script(log, call(ID, NAME, input));
            var ctx = read.runtime("cancel");
            var wire = new ProbeWire(ctx);
            try (var agent = build(capture.install(builder(model, new MemoryMapper(), read)))) {
                var stream = events(agent, ctx, new UserMessage("read"))
                        .doOnNext(wire.bridge::onEvent)
                        .takeUntil(e -> e instanceof ToolResultTextDeltaEvent)
                        .collectList().block(LIMIT);
                assertThat(stream.get(stream.size() - 1)).isInstanceOf(ToolResultTextDeltaEvent.class);
                assertThat(stream).noneMatch(ToolResultEndEvent.class::isInstance);
                assertThat(wire.completed()).isEmpty();
                assertThat(log.count("stream-cancel", "cancel")).isOne();
                var facts = AgentToolExecutionFacts.from(ctx);
                facts.markCancelled();
                wire.bridge.finishCancelledStream();
                wire.bridge.finishCancelledStream();
                wire.out.await();
                String key = read.archive.keySet().iterator().next();
                assertThat(wire.out.names).endsWith("block", "cancel", "done");
                assertThat(wire.completed()).singleElement().satisfies(frame -> {
                    assertThat(frame.toolCallId()).isEqualTo(ID);
                    assertThat(frame.result()).isEqualTo(key);
                    assertThat(frame.status()).isEqualTo("done");
                });
                assertThat(wire.stored).singleElement().satisfies(block -> assertThat(block.getResult()).isEqualTo(key));
                assertThat(facts.toolFact(ID).result()).isSameAs(read.published);
                assertThat(read.subscriptions.get()).isOne();
                assertThat(read.permissions).containsExactly(input);
                assertThat(read.invocations).singleElement().satisfies(p -> assertThat(p.getInput()).isEqualTo(input));
                assertSafe(read, capture, wire);
                checkTracing(capture, mode, key);
                log.add("cancel-backfill", ID, "one-safe-frame");
            }
        }
    }

    @ParameterizedTest
    @EnumSource(value = Fault.class, mode = EnumSource.Mode.EXCLUDE, names = "NONE")
    void negativePathsNeverPublishAFalsePointer(Fault fault) throws Exception {
        try (var log = new Journal("A-fault-" + fault.name().replace('_', '-'));
             var capture = new LabGuardTraceCapture(Mode.CONTENT)) {
            var read = new LongResultProbe(log, fault, false);
            var model = new Script(log, call(ID, NAME, INPUT));
            var ctx = read.runtime("fault");
            var storage = new MemoryMapper();
            var wire = new ProbeWire(ctx);
            try (var agent = build(capture.install(builder(model, storage, read)))) {
                var stream = events(agent, ctx, new UserMessage("read"))
                        .doOnNext(wire.bridge::onEvent).doOnComplete(wire.bridge::onComplete)
                        .collectList().block(LIMIT);
                wire.out.await();
                assertThat(read.archive).isEmpty();
                assertThat(read.permissions).containsExactly(INPUT);
                assertThat(read.subscriptions.get()).isEqualTo(fault == Fault.RULE_DENIED ? 0 : 1);
                assertThat(read.attempts.get()).isEqualTo(fault == Fault.STORE_FAILED ? 1 : 0);
                assertThat(log.values("published")).isEmpty();
                var expected = switch (fault) {
                    case RULE_DENIED -> ToolResultState.DENIED;
                    case INTERRUPTED -> ToolResultState.INTERRUPTED;
                    default -> ToolResultState.ERROR;
                };
                var state = history(agent, ctx);
                assertThat(calls(state)).extracting(ToolUseBlock::getId).containsExactly(ID);
                assertThat(results(state)).singleElement().satisfies(r -> {
                    assertThat(r.getId()).isEqualTo(ID);
                    assertThat(r.getState()).isEqualTo(expected);
                    assertThat(content(r).length()).isLessThan(512);
                });
                assertThat(stream).filteredOn(ToolResultEndEvent.class::isInstance)
                        .singleElement().satisfies(e -> assertThat(((ToolResultEndEvent) e).getState()).isEqualTo(expected));
                assertThat(storage.payload(ctx)).doesNotContain("probe-ref-");
                assertSafe(read, capture, wire, storage.payload(ctx), JsonUtils.getJsonCodec().toJson(model.turns));
                assertThat(capture.bodies()).hasSize(fault == Fault.RULE_DENIED ? 0 : 1);
                log.add("persisted", ID, outcomes(state));
            }
        }
    }

    private static void checkPair(List<Msg> messages, String key) {
        assertThat(calls(messages)).singleElement().satisfies(c -> {
            assertThat(c.getId()).isEqualTo(ID);
            assertThat(c.getName()).isEqualTo(NAME);
        });
        assertThat(results(messages)).singleElement().satisfies(r -> {
            assertThat(r.getId()).isEqualTo(ID);
            assertThat(r.getName()).isEqualTo(NAME);
            assertThat(r.getState()).isEqualTo(ToolResultState.SUCCESS);
            assertThat(content(r).equals(key)).isTrue();
            assertThat(r.getMetadata()).containsEntry("probeRef", key)
                    .containsEntry("sourceVersion", "v-test").containsEntry("partCount", 1);
        });
    }

    private static void assertSafe(LongResultProbe read, LabGuardTraceCapture capture, ProbeWire wire, String... views) {
        String frames = wire == null ? "" : JsonUtils.getJsonCodec().toJson(wire.out.frames);
        String blocks = wire == null ? "" : JsonUtils.getJsonCodec().toJson(wire.stored);
        for (var marker : List.of(read.marker, read.secret, "界".repeat(128), "α".repeat(128))) {
            assertThat(capture.contains(marker)).as("span").isFalse();
            assertThat(capture.logged(marker)).as("logger").isFalse();
            assertThat(frames.contains(marker)).as("SSE").isFalse();
            assertThat(blocks.contains(marker)).as("display").isFalse();
            for (String view : views) {
                assertThat(view.contains(marker)).as("serialized view").isFalse();
            }
        }
    }

    private static void checkTracing(LabGuardTraceCapture capture, Mode mode, String key) {
        if (mode == Mode.OFF) {
            assertThat(capture.bodies()).isEmpty();
            return;
        }
        assertThat(capture.bodies()).singleElement().satisfies(span -> {
            assertThat(capture.callId(span)).isEqualTo(ID);
            assertThat(capture.hasParentBatch(span)).isTrue();
        });
        assertThat(capture.contains(key)).isEqualTo(mode == Mode.CONTENT);
    }
}
