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

import com.nageoffer.ai.ragent.agent.confirm.AgentConfirmPreviews;
import com.nageoffer.ai.ragent.agent.dto.AgentBlock;
import com.nageoffer.ai.ragent.agent.dto.AgentToolProgress;
import com.nageoffer.ai.ragent.agent.service.AgentConversationService;
import com.nageoffer.ai.ragent.agent.service.handler.AgentRunHandle;
import com.nageoffer.ai.ragent.agent.service.handler.AgentStreamEventBridge;
import com.nageoffer.ai.ragent.agent.tool.AgentToolCatalog.ResolvedCatalog;
import com.nageoffer.ai.ragent.agent.tool.AgentToolExecutionFacts;
import com.nageoffer.ai.ragent.agent.trace.AgentTraceContextKeys;
import com.nageoffer.ai.ragent.framework.web.SseEmitterSender;
import com.nageoffer.ai.ragent.framework.web.StreamTaskManager;
import io.agentscope.core.agent.RuntimeContext;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.time.Clock;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static com.nageoffer.ai.ragent.agent.labguard.ProbeRig.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** 保留上游事件桥、收口、帧构造和发送器。只隔离 HTTP 连接、任务注册中心和消息数据库。 */
final class ProbeWire {
    final Emitter out = new Emitter();
    final List<AgentBlock> stored = new CopyOnWriteArrayList<>();
    final AgentStreamEventBridge bridge;
    final AgentRunHandle handle;

    ProbeWire(RuntimeContext ctx) {
        var conversations = mock(AgentConversationService.class);
        when(conversations.addAssistantMessage(any(), any(), any(), any(), any(), any(), any(), any()))
                .thenAnswer(inv -> {
                    List<AgentBlock> blocks = inv.getArgument(4);
                    if (blocks != null) {
                        stored.addAll(blocks);
                    }
                    return "offline-message";
                });
        var facts = AgentToolExecutionFacts.from(ctx);
        handle = new AgentRunHandle(task(ctx), new SseEmitterSender(out), mock(StreamTaskManager.class), facts, ctx);
        bridge = new AgentStreamEventBridge(handle, conversations,
                new ResolvedCatalog("lookup", null, List.of(), List.of(), List.of()),
                ctx.getSessionId(), ctx.getUserId(), "offline", ctx.get(AgentTraceContextKeys.REPLY_TO_MESSAGE_ID),
                Clock.systemUTC(), facts, AgentConfirmPreviews.from(ctx));
    }

    List<AgentToolProgress> completed() {
        return out.data(AgentToolProgress.class).stream().filter(p -> p.ok() != null).toList();
    }

    static final class Emitter extends SseEmitter {
        final List<String> names = new CopyOnWriteArrayList<>();
        final List<Object> frames = new CopyOnWriteArrayList<>();
        final CompletableFuture<Void> ended = new CompletableFuture<>();

        @Override
        public void send(SseEventBuilder message) {
            for (var item : message.build()) {
                Object payload = item.getData();
                if (payload instanceof String line && line.startsWith("event:")) {
                    names.add(line.substring(6).split("\n", 2)[0]);
                }
                frames.add(payload);
            }
        }

        @Override
        public void complete() {
            ended.complete(null);
        }

        void await() throws Exception {
            ended.get(LIMIT.toSeconds(), TimeUnit.SECONDS);
        }

        <T> List<T> data(Class<T> type) {
            return frames.stream().filter(type::isInstance).map(type::cast).toList();
        }
    }
}
