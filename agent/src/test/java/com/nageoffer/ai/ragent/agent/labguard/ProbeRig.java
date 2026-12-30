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

import cn.hutool.json.JSONUtil;
import com.nageoffer.ai.ragent.agent.confirm.AgentConfirmDenialMiddleware;
import com.nageoffer.ai.ragent.agent.confirm.AgentConfirmPreviews;
import com.nageoffer.ai.ragent.agent.dao.mapper.AgentStateMapper;
import com.nageoffer.ai.ragent.agent.state.PgAgentStateStore;
import com.nageoffer.ai.ragent.agent.tool.AgentMcpMeta;
import com.nageoffer.ai.ragent.agent.tool.AgentToolBatchMiddleware;
import com.nageoffer.ai.ragent.agent.tool.AgentToolExecutionFacts;
import com.nageoffer.ai.ragent.agent.trace.AgentTraceContextKeys;
import io.agentscope.core.ReActAgent;
import io.agentscope.core.agent.Agent;
import io.agentscope.core.agent.RuntimeContext;
import io.agentscope.core.event.AgentEvent;
import io.agentscope.core.event.ConfirmResult;
import io.agentscope.core.event.RequireUserConfirmEvent;
import io.agentscope.core.event.ToolCallDeltaEvent;
import io.agentscope.core.event.ToolCallEndEvent;
import io.agentscope.core.event.ToolCallStartEvent;
import io.agentscope.core.event.ToolResultEndEvent;
import io.agentscope.core.event.ToolResultStartEvent;
import io.agentscope.core.event.ToolResultTextDeltaEvent;
import io.agentscope.core.event.UserConfirmResultEvent;
import io.agentscope.core.message.ContentBlock;
import io.agentscope.core.message.Msg;
import io.agentscope.core.message.TextBlock;
import io.agentscope.core.message.ToolCallState;
import io.agentscope.core.message.ToolResultBlock;
import io.agentscope.core.message.ToolUseBlock;
import io.agentscope.core.message.UserMessage;
import io.agentscope.core.middleware.ActingInput;
import io.agentscope.core.middleware.MiddlewareBase;
import io.agentscope.core.model.ChatResponse;
import io.agentscope.core.model.GenerateOptions;
import io.agentscope.core.model.Model;
import io.agentscope.core.model.ToolSchema;
import io.agentscope.core.permission.PermissionContextState;
import io.agentscope.core.permission.PermissionMode;
import io.agentscope.core.tool.AgentTool;
import io.agentscope.core.tool.Toolkit;
import io.agentscope.core.tool.mcp.McpMeta;
import reactor.core.publisher.Flux;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** 只替换模型和存储介质。所有确认、调度、回填与存盘均由真实 SDK 驱动。 */
final class ProbeRig {
    static final Duration LIMIT = Duration.ofSeconds(12);
    static final String PERSONA = "offline reviewer";
    static final String SEGMENT = "probe.segment";
    static final String JOURNAL = "probe.journal";

    private ProbeRig() {
    }

    static RuntimeContext context(Journal log, String task) {
        return context(log, "u1", "c1", "q1", task);
    }

    static RuntimeContext context(Journal log, String user, String session, String question, String task) {
        return RuntimeContext.builder().userId(user).sessionId(session)
                .put(AgentTraceContextKeys.REPLY_TO_MESSAGE_ID, question)
                .put(AgentTraceContextKeys.TASK_ID, task)
                .put(AgentToolExecutionFacts.RUNTIME_CONTEXT_KEY, new AgentToolExecutionFacts(task, Clock.systemUTC()))
                .put(AgentConfirmPreviews.RUNTIME_CONTEXT_KEY, new AgentConfirmPreviews())
                .put(McpMeta.class, new McpMeta(AgentMcpMeta.ofUser(user)))
                .put(JOURNAL, log).build();
    }

    static String task(RuntimeContext ctx) {
        return ctx.get(AgentTraceContextKeys.TASK_ID);
    }

    static String logicalTurn(RuntimeContext ctx) {
        return ctx.getUserId() + "/" + ctx.getSessionId() + "/" + ctx.get(AgentTraceContextKeys.REPLY_TO_MESSAGE_ID);
    }

    static ReActAgent.Builder builder(Model model, MemoryMapper storage, AgentTool... tools) {
        Toolkit toolkit = new Toolkit();
        for (var tool : tools) {
            toolkit.registerAgentTool(tool);
        }
        return ReActAgent.builder().name("offline").sysPrompt(PERSONA).toolkit(toolkit)
                .model(model).maxIters(5).maxRetries(1).enablePendingToolRecovery(true)
                .permissionContext(PermissionContextState.builder().mode(PermissionMode.DEFAULT).build())
                .stateStore(new PgAgentStateStore(storage));
    }

    static ReActAgent build(ReActAgent.Builder builder) {
        return builder.middleware(new AgentConfirmDenialMiddleware())
                .middleware(new ActingObserver()).middleware(new AgentToolBatchMiddleware()).build();
    }

    static List<Msg> history(ReActAgent agent, RuntimeContext ctx) {
        return agent.getAgentState(ctx.getUserId(), ctx.getSessionId()).getContext();
    }

    static Msg decision(ReActAgent agent, RuntimeContext ctx, boolean approve) {
        List<ConfirmResult> decisions = calls(history(agent, ctx)).stream()
                .filter(c -> c.getState() == ToolCallState.ASKING)
                .map(c -> new ConfirmResult(approve, c)).toList();
        assertThat(decisions).hasSize(1);
        return UserMessage.builder().metadata(Map.of(Msg.METADATA_CONFIRM_RESULTS, decisions)).build();
    }

    static Flux<AgentEvent> events(ReActAgent agent, RuntimeContext ctx, Msg input) {
        Journal log = ctx.get(JOURNAL);
        String task = task(ctx);
        log.add("run", task, logicalTurn(ctx));
        return agent.streamEvents(input, ctx)
                .doOnNext(event -> log.event(task, event))
                .doOnComplete(() -> log.add("stream-complete", task, "ok"))
                .doOnCancel(() -> log.add("stream-cancel", task, "cancel"))
                .contextWrite(view -> view.put(SEGMENT, task));
    }

    static List<AgentEvent> run(ReActAgent agent, RuntimeContext ctx, Msg msg) {
        return events(agent, ctx, msg).collectList().block(LIMIT);
    }

    static List<ToolUseBlock> calls(List<Msg> messages) {
        return messages.stream().flatMap(m -> m.getContentBlocks(ToolUseBlock.class).stream()).toList();
    }

    static List<ToolResultBlock> results(List<Msg> messages) {
        return messages.stream().flatMap(m -> m.getContentBlocks(ToolResultBlock.class).stream()).toList();
    }

    static String content(ToolResultBlock result) {
        return result.getOutput().stream().filter(TextBlock.class::isInstance).map(TextBlock.class::cast)
                .map(TextBlock::getText).collect(Collectors.joining());
    }

    static String ids(List<ToolUseBlock> calls) {
        return calls.stream().map(ToolUseBlock::getId).collect(Collectors.joining(","));
    }

    static String outcomes(List<Msg> messages) {
        return results(messages).stream().map(r -> r.getId() + "=" + r.getState()).collect(Collectors.joining(","));
    }

    static TextBlock text(String body) {
        return TextBlock.builder().text(body).build();
    }

    static ToolUseBlock call(String id, String name, Map<String, Object> input) {
        return ToolUseBlock.builder().name(name).id(id).input(input).content(JSONUtil.toJsonStr(input)).build();
    }

    static ChatResponse propose(ToolUseBlock... calls) {
        return ChatResponse.builder().content(Arrays.<ContentBlock>asList(calls)).finishReason("tool_calls").build();
    }

    static ChatResponse stop() {
        return ChatResponse.builder().content(List.of(text("finished"))).finishReason("stop").build();
    }

    record Turn(int index, List<Msg> messages, List<String> tools) {
    }

    static final class Script implements Model {
        final List<Turn> turns = new CopyOnWriteArrayList<>();
        final AtomicInteger subscriptions = new AtomicInteger();
        private final Journal log;
        private final Function<Turn, ChatResponse> response;

        Script(Journal log, ToolUseBlock... batch) {
            this(log, turn -> turn.index() == 0 ? propose(batch) : stop());
        }

        Script(Journal log, Function<Turn, ChatResponse> response) {
            this.log = log;
            this.response = response;
        }

        @Override
        public Flux<ChatResponse> stream(List<Msg> messages, List<ToolSchema> tools, GenerateOptions options) {
            return Flux.deferContextual(view -> {
                RuntimeContext runtime = view.getOrDefault(io.agentscope.core.agent.AgentBase.RUNTIME_CONTEXT_KEY, null);
                String segment = view.getOrDefault(SEGMENT, runtime == null ? "absent" : task(runtime));
                var turn = new Turn(subscriptions.getAndIncrement(), List.copyOf(messages),
                        tools == null ? List.of() : tools.stream().map(ToolSchema::getName).toList());
                turns.add(turn);
                log.add("model-input", segment, outcomes(turn.messages()));
                ChatResponse reply = response.apply(turn);
                var batch = reply.getContent().stream().filter(ToolUseBlock.class::isInstance)
                        .map(ToolUseBlock.class::cast).toList();
                log.add(batch.isEmpty() ? "model-stop" : "model-batch", segment, ids(batch));
                return Flux.just(reply);
            });
        }

        @Override
        public String getModelName() {
            return "labguard-script";
        }
    }

    private static final class ActingObserver implements MiddlewareBase {
        @Override
        public Flux<AgentEvent> onActing(Agent agent, RuntimeContext ctx, ActingInput input,
                                         Function<ActingInput, Flux<AgentEvent>> next) {
            Journal log = ctx.get(JOURNAL);
            log.add("onActing", task(ctx), ids(input.toolCalls()));
            return next.apply(input);
        }
    }

    /** 只有 UTF-8 字节跨实例存活，不保留 AgentState 或 Msg 的 Java 引用。 */
    static final class MemoryMapper implements AgentStateMapper {
        record Key(String user, String session, String stateKey) {
            boolean matches(String u, String s) {
                return user.equals(u) && session.equals(s);
            }
        }

        private final Map<Key, byte[]> bytes = new ConcurrentHashMap<>();
        final AtomicInteger reads = new AtomicInteger();
        final AtomicInteger writes = new AtomicInteger();

        @Override
        public void upsert(String user, String session, String key, String payload) {
            bytes.put(new Key(user, session, key), payload.getBytes(StandardCharsets.UTF_8));
            writes.incrementAndGet();
        }

        @Override
        public String selectPayload(String user, String session, String key) {
            reads.incrementAndGet();
            var data = bytes.get(new Key(user, session, key));
            return data == null ? null : new String(data, StandardCharsets.UTF_8);
        }

        String payload(RuntimeContext ctx) {
            return bytes.entrySet().stream().filter(e -> e.getKey().matches(ctx.getUserId(), ctx.getSessionId()))
                    .map(e -> new String(e.getValue(), StandardCharsets.UTF_8)).collect(Collectors.joining("\n"));
        }

        @Override
        public boolean exists(String user, String session) {
            return bytes.keySet().stream().anyMatch(k -> k.matches(user, session));
        }

        @Override
        public void deleteBySession(String user, String session) {
            bytes.keySet().removeIf(k -> k.matches(user, session));
        }

        @Override
        public void deleteByKey(String user, String session, String key) {
            bytes.remove(new Key(user, session, key));
        }

        @Override
        public List<String> selectSessionIds(String user) {
            return bytes.keySet().stream().filter(k -> k.user.equals(user)).map(Key::session).distinct().toList();
        }
    }

    /** 持久证据只容纳事件类型、合成 ID、状态、计数和耗时。禁止传入正文、参数或异常文本。 */
    static final class Journal implements AutoCloseable {
        private final List<Entry> entries = new ArrayList<>();
        private final long start = System.nanoTime();
        private final String name;

        record Entry(int seq, long ns, String stage, String id, String detail) {
        }

        Journal(String name) {
            this.name = name;
        }

        synchronized void add(String stage, String id, String detail) {
            entries.add(new Entry(entries.size() + 1, System.nanoTime() - start, stage, id, detail));
        }

        void event(String task, AgentEvent e) {
            String id = "-";
            String detail = task;
            if (e instanceof ToolCallStartEvent a) {
                id = a.getToolCallId();
            } else if (e instanceof ToolCallDeltaEvent a) {
                id = a.getToolCallId();
            } else if (e instanceof ToolCallEndEvent a) {
                id = a.getToolCallId();
            } else if (e instanceof ToolResultStartEvent a) {
                id = a.getToolCallId();
            } else if (e instanceof ToolResultTextDeltaEvent a) {
                id = a.getToolCallId();
                detail += "/chars=" + a.getDelta().length();
            } else if (e instanceof ToolResultEndEvent a) {
                id = a.getToolCallId();
                detail += "/" + a.getState();
            } else if (e instanceof RequireUserConfirmEvent a) {
                id = ids(a.getToolCalls());
            } else if (e instanceof UserConfirmResultEvent a) {
                id = ids(a.getConfirmResults().stream().map(ConfirmResult::getToolCall).toList());
                detail += "/" + a.getConfirmResults().stream().map(d -> d.isConfirmed() ? "approve" : "deny")
                        .collect(Collectors.joining(","));
            }
            add(e.getType().name(), id, detail);
        }

        synchronized List<String> values(String stage) {
            return entries.stream().filter(e -> e.stage.equals(stage)).map(Entry::detail).toList();
        }

        synchronized long count(String stage, String id) {
            return entries.stream().filter(e -> e.stage.equals(stage) && e.id.equals(id)).count();
        }

        synchronized int position(String stage, String id) {
            return entries.stream().filter(e -> e.stage.equals(stage) && e.id.equals(id))
                    .mapToInt(Entry::seq).findFirst().orElseThrow(() -> new AssertionError(stage + "/" + id));
        }

        @Override
        public synchronized void close() throws IOException {
            String dir = System.getenv("LABGUARD_PROBE_DIR");
            if (dir == null || dir.isBlank()) {
                return;
            }
            assertThat(name).matches("[a-zA-Z0-9-]+");
            StringBuilder tsv = new StringBuilder("seq\tnanoOffset\tstage\tid\tdetail\n");
            long last = 0;
            for (Entry e : entries) {
                assertThat(e.ns).isGreaterThanOrEqualTo(last);
                last = e.ns;
                tsv.append(e.seq).append('\t').append(e.ns).append('\t').append(e.stage)
                        .append('\t').append(e.id).append('\t').append(e.detail).append('\n');
            }
            Files.writeString(Path.of(dir).resolve(name + ".tsv"), tsv, StandardOpenOption.CREATE_NEW);
        }
    }
}
