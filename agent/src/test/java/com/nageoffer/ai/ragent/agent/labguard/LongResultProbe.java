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
import com.nageoffer.ai.ragent.agent.trace.AgentToolBodyTracer;
import com.nageoffer.ai.ragent.framework.cancellation.TaskCancellation;
import io.agentscope.core.agent.RuntimeContext;
import io.agentscope.core.message.ToolResultBlock;
import io.agentscope.core.message.ToolResultState;
import io.agentscope.core.permission.PermissionContextState;
import io.agentscope.core.permission.PermissionDecision;
import io.agentscope.core.tool.ToolBase;
import io.agentscope.core.tool.ToolCallParam;
import reactor.core.publisher.Mono;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static com.nageoffer.ai.ragent.agent.labguard.ProbeRig.*;
import static com.nageoffer.ai.ragent.agent.labguard.ProbeTools.*;

/** 单工具契约实验，不提供业务存储、目录或回读工具。 */
final class LongResultProbe extends Decorator {
    static final String NAME = "offline_read";
    static final String ID = "read-1";
    static final String SERVER_ARGUMENT = "probe.server.argument";

    enum Fault {
        NONE, RULE_DENIED, ERROR_OBJECT, EXCEPTION, INTERRUPTED, STORE_FAILED
    }

    final String marker = "LG-INNER-" + UUID.randomUUID();
    final String secret = "LG-ARG-" + UUID.randomUUID();
    final String original = "开头🧭" + "界".repeat(9_000) + marker + "α".repeat(9_000) + "𠀀结尾";
    final Map<String, String> archive = new ConcurrentHashMap<>();
    final AtomicInteger attempts = new AtomicInteger();
    final AtomicInteger subscriptions = new AtomicInteger();
    final Fault fault;
    private final boolean late;
    volatile ToolResultBlock raw;
    volatile ToolResultBlock published;
    volatile String backendArgument;

    LongResultProbe(Journal log, Fault fault, boolean late) {
        super(new Source(), log);
        this.fault = fault;
        this.late = late;
    }

    RuntimeContext runtime(String task) {
        RuntimeContext ctx = context(log, task);
        ctx.put(LongResultProbe.class, this);
        ctx.put(SERVER_ARGUMENT, secret);
        return ctx;
    }

    @Override
    public Mono<ToolResultBlock> callAsync(ToolCallParam param) {
        String id = param.getToolUseBlock().getId();
        if (late) {
            // 反例。最外层 map 发生在上游追踪器登记第一份结果之后。
            return AgentToolBodyTracer.trace(this, param, () -> super.callAsync(param))
                    .map(this::shorten);
        }
        return AgentToolBodyTracer.trace(this, param,
                        () -> super.callAsync(param).map(this::shorten))
                .doOnNext(result -> {
                    var recorded = AgentToolExecutionFacts.from(param.getRuntimeContext()).toolFact(id).result();
                    log.add("after-trace", id, recorded == result ? "same" : "different");
                });
    }

    private ToolResultBlock shorten(ToolResultBlock source) {
        raw = source;
        if (source.getState() != ToolResultState.SUCCESS || content(source).length() <= 16_000) {
            published = source;
            return source;
        }
        attempts.incrementAndGet();
        String id = source.getId();
        String key = "probe-ref-" + UUID.randomUUID();
        try {
            if (fault == Fault.STORE_FAILED) {
                throw new IllegalStateException("controlled failure");
            }
            archive.put(key, content(source));
            log.add("saved", id, "chars=" + archive.get(key).length());
        } catch (IllegalStateException fail) {
            log.add("save-failed", id, "bounded");
            published = ToolResultBlock.error("storage unavailable").withIdAndName(id, source.getName());
            return published;
        }
        Map<String, Object> meta = new HashMap<>(source.getMetadata());
        meta.put("probeRef", key);
        published = new ToolResultBlock(id, source.getName(), List.of(text(key)), meta, source.getState());
        log.add("published", id, "chars=" + key.length());
        return published;
    }

    private static final class Source extends ToolBase {
        Source() {
            super(ToolBase.builder().name(NAME).description("read one synthetic document")
                    .inputSchema(SCHEMA).readOnly(true).concurrencySafe(true));
        }

        @Override
        public Mono<PermissionDecision> checkPermissions(Map<String, Object> input, PermissionContextState state) {
            return Mono.deferContextual(view -> {
                RuntimeContext ctx = view.get(io.agentscope.core.agent.AgentBase.RUNTIME_CONTEXT_KEY);
                LongResultProbe probe = ctx.get(LongResultProbe.class);
                return Mono.just(probe.fault == Fault.RULE_DENIED
                        ? PermissionDecision.deny("policy") : PermissionDecision.allow("read"));
            });
        }

        @Override
        public Mono<ToolResultBlock> callAsync(ToolCallParam param) {
            return Mono.defer(() -> {
                RuntimeContext ctx = param.getRuntimeContext();
                LongResultProbe probe = ctx.get(LongResultProbe.class);
                String id = param.getToolUseBlock().getId();
                probe.subscriptions.incrementAndGet();
                probe.log.add("body", id, task(ctx));
                probe.backendArgument = ctx.get(SERVER_ARGUMENT);
                return switch (probe.fault) {
                    case EXCEPTION -> Mono.error(new IllegalArgumentException("controlled tool failure"));
                    case ERROR_OBJECT -> Mono.just(ToolResultBlock.error("read failed").withIdAndName(id, NAME));
                    case INTERRUPTED -> Mono.<ToolResultBlock>error(new CancellationException("cancelled"))
                            .onErrorResume(TaskCancellation::isCancellation, ignored -> {
                                AgentToolExecutionFacts.from(ctx).markInterrupted();
                                return Mono.just(ToolResultBlock.text("interrupted").withIdAndName(id, NAME)
                                        .withState(ToolResultState.INTERRUPTED));
                            });
                    default -> Mono.just(new ToolResultBlock(id, NAME, List.of(text(probe.original)),
                            Map.of("sourceVersion", "v-test", "partCount", 1), ToolResultState.SUCCESS));
                };
            });
        }
    }
}
