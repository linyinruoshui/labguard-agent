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

import com.nageoffer.ai.ragent.agent.trace.AgentToolBodyTracer;
import io.agentscope.core.agent.AgentBase;
import io.agentscope.core.agent.RuntimeContext;
import io.agentscope.core.message.Msg;
import io.agentscope.core.message.ToolResultBlock;
import io.agentscope.core.message.ToolResultState;
import io.agentscope.core.message.ToolUseBlock;
import io.agentscope.core.permission.PermissionContextState;
import io.agentscope.core.permission.PermissionDecision;
import io.agentscope.core.tool.ToolBase;
import io.agentscope.core.tool.ToolCallParam;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static com.nageoffer.ai.ragent.agent.labguard.ProbeRig.*;
import static com.nageoffer.ai.ragent.agent.labguard.ProbeTools.*;
import static org.assertj.core.api.Assertions.assertThat;

/** 可控的离线 I/O。每个端点只知道自己，所有端点都由 SDK 订阅，测试线程只释放外部完成信号。 */
final class BatchProbe extends ToolBase {
    enum Behavior {
        OK, HOLD, DENY, TIMEOUT, ERROR, INTERRUPTED
    }

    private final Journal log;
    private final String id;
    private final Behavior mode;
    private final boolean controlled;
    private final CompletableFuture<Void> release = new CompletableFuture<>();
    final CompletableFuture<Void> started = new CompletableFuture<>();
    final CompletableFuture<Void> exited = new CompletableFuture<>();
    final AtomicInteger writes = new AtomicInteger();

    BatchProbe(Journal log, String id, Behavior mode) {
        this(log, id, mode, false);
    }

    BatchProbe(Journal log, String id, Behavior mode, boolean controlled) {
        super(ToolBase.builder().name("local_" + id).description("offline " + id).inputSchema(SCHEMA)
                .readOnly(id.startsWith("R")).concurrencySafe(id.startsWith("R")));
        this.log = log;
        this.id = id;
        this.mode = mode;
        this.controlled = controlled;
    }

    ToolUseBlock request() {
        return call(id, getName(), INPUT);
    }

    @Override
    public Mono<PermissionDecision> checkPermissions(Map<String, Object> input, PermissionContextState state) {
        return Mono.deferContextual(view -> {
            RuntimeContext ctx = view.get(AgentBase.RUNTIME_CONTEXT_KEY);
            log.add("permission", id, task(ctx) + "/" + state.getMode());
            assertThat(input).isEqualTo(INPUT);
            var decision = mode == Behavior.DENY ? PermissionDecision.deny("policy")
                    : PermissionDecision.allow("local test only");
            log.add("decision", id, decision.getBehavior().name());
            return Mono.just(decision);
        });
    }

    @Override
    public Mono<ToolResultBlock> callAsync(ToolCallParam param) {
        return AgentToolBodyTracer.trace(this, param, () -> Mono.defer(() -> {
            String task = task(param.getRuntimeContext());
            assertThat(param.getToolUseBlock().getId()).isEqualTo(id);
            log.add("subscribe", id, task);
            log.add("start", id, task + "/" + mode);
            if (!isReadOnly()) {
                log.add("write", id, String.valueOf(writes.incrementAndGet()));
            }
            if (mode == Behavior.HOLD) {
                // 模拟不响应取消的后端，真实退出以此 future 完成为准，不能拿 doFinally 充当退出。
                var backend = release.thenApply(ignored -> finish(ToolResultState.SUCCESS));
                return Mono.fromFuture(backend, true).doOnRequest(n -> started.complete(null))
                        .doOnCancel(() -> log.add("io-cancel", id, task));
            }
            started.complete(null);
            return controlled ? Mono.fromFuture(release, true).then(Mono.defer(() -> complete(task))) : complete(task);
        })).doFinally(signal -> log.add("publisher-end", id, signal.name()));
    }

    private Mono<ToolResultBlock> complete(String task) {
        return switch (mode) {
            case TIMEOUT -> Mono.<ToolResultBlock>never().timeout(Mono.just("deadline"))
                    .doOnError(TimeoutException.class, error -> {
                        log.add("timeout", id, task);
                        exit("TIMEOUT");
                    });
            case ERROR -> Mono.just(finish(ToolResultState.ERROR));
            case INTERRUPTED -> Mono.just(finish(ToolResultState.INTERRUPTED));
            case OK -> Mono.just(finish(ToolResultState.SUCCESS));
            default -> throw new AssertionError("unexpected body for " + mode);
        };
    }

    void release() {
        if (!release.isDone()) {
            log.add("io-release", id, "external");
            release.complete(null);
        }
    }

    private ToolResultBlock finish(ToolResultState state) {
        var result = ToolResultBlock.text(id + " " + state).withIdAndName(id, getName()).withState(state);
        exit(state.name());
        return result;
    }

    private void exit(String terminal) {
        log.add("exit", id, terminal);
        exited.complete(null);
    }

    static void snapshot(Journal log, String stage, List<Msg> messages) {
        log.add("states", stage, calls(messages).stream().map(c -> c.getId() + "=" + c.getState())
                .collect(Collectors.joining(",")));
        log.add("results", stage, outcomes(messages));
    }

    static void assertPairs(List<Msg> messages, String... expected) {
        var requests = calls(messages);
        assertThat(requests).extracting(ToolUseBlock::getId).containsExactly(expected);
        assertThat(results(messages)).extracting(ToolResultBlock::getId).containsExactlyInAnyOrder(expected);
        for (var request : requests) {
            assertThat(results(messages)).filteredOn(r -> r.getId().equals(request.getId()))
                    .singleElement().satisfies(r -> {
                        assertThat(r.getName()).isEqualTo(request.getName());
                        assertThat(r.getState()).isNotNull().isNotEqualTo(ToolResultState.RUNNING);
                    });
        }
    }
}
