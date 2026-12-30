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

import com.alibaba.ttl.TtlCallable;
import com.nageoffer.ai.ragent.agent.tool.AgentToolExecutionFacts;
import com.nageoffer.ai.ragent.agent.trace.AgentToolBodyTracer;
import com.nageoffer.ai.ragent.agent.trace.LabGuardTraceCapture;
import com.nageoffer.ai.ragent.framework.context.LoginUser;
import com.nageoffer.ai.ragent.framework.context.UserContext;
import io.agentscope.core.agent.AgentBase;
import io.agentscope.core.agent.RuntimeContext;
import io.agentscope.core.event.AgentEvent;
import io.agentscope.core.message.ToolResultBlock;
import io.agentscope.core.message.ToolResultState;
import io.agentscope.core.message.UserMessage;
import io.agentscope.core.permission.PermissionContextState;
import io.agentscope.core.permission.PermissionDecision;
import io.agentscope.core.tool.ToolBase;
import io.agentscope.core.tool.ToolCallParam;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.context.Context;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static com.nageoffer.ai.ragent.agent.labguard.ProbeRig.*;
import static org.assertj.core.api.Assertions.assertThat;

@Isolated
@Timeout(40)
class LabGuardContextIsolationTest {
    private static final String NAME = "identity_read";
    private static final String ID = "same-id";
    private static final String UNTRUSTED = "forged";

    @Test
    void sharedAgentKeepsThreeOverlappingCallsAndOneCancellationIsolated() throws Exception {
        try (var log = new Journal("A-isolation");
             var capture = new LabGuardTraceCapture(LabGuardTraceCapture.Mode.METADATA)) {
            var pool = new CleanPool();
            pool.prestartAllCoreThreads();
            var workers = Schedulers.fromExecutorService(pool);
            var storage = new MemoryMapper();
            var script = new Script(log, turn -> results(turn.messages()).isEmpty()
                    ? propose(call(ID, NAME, Map.of("userId", UNTRUSTED, "sessionId", UNTRUSTED))) : stop());
            var tool = new ScopeTool(workers);
            List<RuntimeContext> scopes = List.of(
                    context(log, "u1", "c1", "q1", "a"),
                    context(log, "u1", "c2", "q1", "b"),
                    context(log, "u2", "c1", "q1", "c"));
            List<CompletableFuture<List<AgentEvent>>> requests = new ArrayList<>();
            try (var agent = build(capture.install(builder(script, storage, tool)))) {
                for (RuntimeContext ctx : scopes) {
                    ctx.put(Signal.class, new Signal());
                    // 请求入口从认证上下文取得登录对象，在订阅前交给请求自己的 Reactor Context。
                    UserContext.set(LoginUser.builder().userId(ctx.getUserId()).build());
                    try {
                        LoginUser login = UserContext.requireUser();
                        requests.add(events(agent, ctx, new UserMessage("lookup"))
                                .contextWrite(view -> view.put(LoginUser.class, login))
                                .collectList().toFuture());
                    } finally {
                        UserContext.clear();
                    }
                }
                for (var ctx : scopes) {
                    Signal signal = ctx.get(Signal.class);
                    signal.ready.get(6, TimeUnit.SECONDS);
                    assertThat(signal.observation.scope()).isEqualTo(logicalTurn(ctx));
                    assertThat(signal.observation.user()).isEqualTo(ctx.getUserId());
                    assertThat(signal.observation.task()).isEqualTo(task(ctx));
                    assertThat(signal.observation.onWorker()).isTrue();
                    assertThat(signal.observation.span()).isNotBlank();
                    assertThat(signal.observation.span()).isEqualTo(signal.bodySpan);
                }
                assertThat(requests).noneMatch(CompletableFuture::isDone);
                var cancelled = scopes.get(1);
                AgentToolExecutionFacts.from(cancelled).markCancelled();
                assertThat(requests.get(1).cancel(true)).isTrue();
                cancelled.get(Signal.class).cancelled.get(4, TimeUnit.SECONDS);
                for (int i : List.of(2, 0)) {
                    var ctx = scopes.get(i);
                    var signal = ctx.get(Signal.class);
                    assertThat(signal.cancelled).isNotDone();
                    assertThat(signal.release.tryEmitValue("go")).isEqualTo(Sinks.EmitResult.OK);
                    requests.get(i).get(5, TimeUnit.SECONDS);
                    var result = results(history(agent, ctx));
                    assertThat(result).singleElement().satisfies(r -> {
                        assertThat(r.getId()).isEqualTo(ID);
                        assertThat(r.getState()).isEqualTo(ToolResultState.SUCCESS);
                        assertThat(content(r)).isEqualTo(logicalTurn(ctx));
                    });
                    assertThat(AgentToolExecutionFacts.from(ctx).terminationAt()).isNull();
                    assertThat(storage.payload(ctx)).contains(logicalTurn(ctx));
                    for (var other : scopes) {
                        if (other != ctx) {
                            assertThat(storage.payload(ctx)).doesNotContain(logicalTurn(other));
                        }
                    }
                }
                var fact = AgentToolExecutionFacts.from(cancelled).toolFact(ID);
                assertThat(fact.result()).isNull();
                assertThat(fact.endedAt()).isEqualTo(AgentToolExecutionFacts.from(cancelled).cancelledAt());
                assertThat(storage.payload(cancelled)).doesNotContain(logicalTurn(cancelled));
                assertThat(script.turns).hasSize(5);
                assertThat(capture.bodies()).hasSize(3);
                assertThat(capture.bodies().stream().map(s -> s.getTraceId()).distinct().count()).isEqualTo(3);
                for (var ctx : scopes) {
                    var signal = ctx.get(Signal.class);
                    assertThat(capture.bodies()).filteredOn(s -> s.getSpanId().equals(signal.bodySpan)).hasSize(1);
                    assertThat(signal.entries.get()).isOne();
                }
                pool.checked.get(5, TimeUnit.SECONDS);
                assertThat(pool.dirty).isEmpty();
                assertThat(UserContext.hasUser()).isFalse();
                assertThat(Span.current().getSpanContext().isValid()).isFalse();
                log.add("cleanup", "all", "ttl-and-otel-clean");
            } finally {
                requests.forEach(f -> f.cancel(true));
                workers.dispose();
                pool.shutdownNow();
                assertThat(pool.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rejectsMissingOrMismatchedPrincipalEvenWhenModelGuessesTheRuntimeUser(boolean supplied) throws Exception {
        try (var log = new Journal(supplied ? "A-wrong-principal" : "A-absent-principal")) {
            var ctx = context(log, "identity");
            Signal signal = new Signal();
            ctx.put(Signal.class, signal);
            var model = new Script(log, call(ID, NAME, Map.of("userId", "u1", "sessionId", "c1")));
            var tool = new ScopeTool(Schedulers.immediate());
            try (var agent = build(builder(model, new MemoryMapper(), tool))) {
                var stream = events(agent, ctx, new UserMessage("lookup"));
                if (supplied) {
                    stream = stream.contextWrite(v -> v.put(LoginUser.class, LoginUser.builder().userId("u2").build()));
                }
                stream.blockLast(LIMIT);
                assertThat(log.values("identity-check")).containsExactly("DENY");
                assertThat(signal.entries.get()).isZero();
                assertThat(signal.bodySpan).isNull();
                assertThat(results(history(agent, ctx))).singleElement().satisfies(r -> {
                    assertThat(r.getId()).isEqualTo(ID);
                    assertThat(r.getState()).isEqualTo(ToolResultState.DENIED);
                });
                assertThat(outcomes(model.turns.get(1).messages())).isEqualTo(ID + "=DENIED");
                assertThat(UserContext.hasUser()).isFalse();
            }
        }
    }

    private record Observation(String scope, String task, String user, String span, boolean onWorker) {
    }

    private static final class Signal {
        final AtomicInteger entries = new AtomicInteger();
        final Sinks.One<String> release = Sinks.one();
        final CompletableFuture<Void> ready = new CompletableFuture<>();
        final CompletableFuture<Void> cancelled = new CompletableFuture<>();
        volatile Observation observation;
        volatile String bodySpan;
    }

    /** 每次订阅从 RuntimeContext 取本次信号。共享工具只保存受限线程池。 */
    private static final class ScopeTool extends ToolBase {
        private final Scheduler workers;

        ScopeTool(Scheduler workers) {
            super(ToolBase.builder().name(NAME).description("isolation")
                    .inputSchema(Map.of("type", "object", "properties", Map.of(
                            "userId", Map.of("type", "string"), "sessionId", Map.of("type", "string"))))
                    .readOnly(true).concurrencySafe(true));
            this.workers = workers;
        }

        @Override
        public Mono<PermissionDecision> checkPermissions(Map<String, Object> input, PermissionContextState state) {
            return Mono.deferContextual(view -> {
                RuntimeContext ctx = view.get(AgentBase.RUNTIME_CONTEXT_KEY);
                LoginUser principal = view.getOrDefault(LoginUser.class, null);
                boolean matches = principal != null && ctx.getUserId().equals(principal.getUserId());
                Journal log = ctx.get(JOURNAL);
                log.add("identity-check", task(ctx), matches ? "ALLOW" : "DENY");
                return Mono.just(matches ? PermissionDecision.allow("authenticated") : PermissionDecision.deny("mismatch"));
            });
        }

        @Override
        public Mono<ToolResultBlock> callAsync(ToolCallParam param) {
            return AgentToolBodyTracer.trace(this, param, () -> {
                Context otel = Context.current();
                RuntimeContext runtime = param.getRuntimeContext();
                Journal log = runtime.get(JOURNAL);
                Signal signal = runtime.get(Signal.class);
                signal.bodySpan = Span.fromContext(otel).getSpanContext().getSpanId();
                return Mono.deferContextual(view -> {
                    String segment = view.get(SEGMENT);
                    RuntimeContext fromReactor = view.get(AgentBase.RUNTIME_CONTEXT_KEY);
                    assertThat(logicalTurn(fromReactor)).isEqualTo(logicalTurn(runtime));
                    assertThat(param.getInput()).containsEntry("userId", UNTRUSTED).containsEntry("sessionId", UNTRUSTED);
                    LoginUser principal = view.get(LoginUser.class);
                    assertThat(principal.getUserId()).isEqualTo(runtime.getUserId());
                    signal.entries.incrementAndGet();
                    Callable<Observation> action = () -> new Observation(logicalTurn(runtime), segment,
                            UserContext.requireUser().getUserId(), Span.current().getSpanContext().getSpanId(),
                            Thread.currentThread().getName().startsWith("labguard-"));
                    Callable<Observation> bound;
                    LoginUser before = UserContext.get();
                    try {
                        UserContext.set(principal);
                        bound = TtlCallable.get(otel.wrap(action));
                    } finally {
                        if (before == null) {
                            UserContext.clear();
                        } else {
                            UserContext.set(before);
                        }
                    }
                    return Mono.fromCallable(bound).subscribeOn(workers)
                            .flatMap(observed -> {
                                signal.observation = observed;
                                log.add("worker", segment, observed.scope());
                                return signal.release.asMono()
                                        .doOnSubscribe(ignored -> signal.ready.complete(null))
                                        .map(ignored -> ToolResultBlock.text(observed.scope()).withIdAndName(ID, NAME)
                                                .withState(ToolResultState.SUCCESS))
                                        .doOnCancel(() -> {
                                            log.add("worker-cancel", segment, "cancel");
                                            signal.cancelled.complete(null);
                                        });
                            });
                });
            });
        }
    }

    /** 在每次调度任务退出后，从原始工作线程检查泄漏，不依赖下一次任务刚好复用该线程。 */
    private static final class CleanPool extends ThreadPoolExecutor {
        final Map<Long, Boolean> dirty = new ConcurrentHashMap<>();
        final CompletableFuture<Void> checked = new CompletableFuture<>();
        private final AtomicInteger finished = new AtomicInteger();

        CleanPool() {
            super(3, 3, 0, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>(),
                    r -> new Thread(null, r, "labguard-scope", 0, false));
        }

        @Override
        protected void afterExecute(Runnable r, Throwable problem) {
            if (UserContext.hasUser() || Span.current().getSpanContext().isValid() || problem != null) {
                dirty.put(Thread.currentThread().getId(), true);
            }
            if (finished.incrementAndGet() == 3) {
                checked.complete(null);
            }
        }
    }
}
