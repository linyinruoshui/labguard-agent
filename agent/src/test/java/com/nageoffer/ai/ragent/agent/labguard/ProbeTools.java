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
import com.nageoffer.ai.ragent.agent.skill.AgentSkillMaskingMiddleware;
import com.nageoffer.ai.ragent.agent.tool.AgentMcpClients;
import com.nageoffer.ai.ragent.agent.tool.AgentMcpMeta;
import com.nageoffer.ai.ragent.agent.tool.AgentToolCatalog.McpToolBinding;
import com.nageoffer.ai.ragent.agent.tool.McpToolProxy;
import io.agentscope.core.agent.AgentBase;
import io.agentscope.core.agent.RuntimeContext;
import io.agentscope.core.message.ToolResultBlock;
import io.agentscope.core.permission.PermissionContextState;
import io.agentscope.core.permission.PermissionDecision;
import io.agentscope.core.permission.PermissionRule;
import io.agentscope.core.tool.ToolBase;
import io.agentscope.core.tool.ToolCallParam;
import io.agentscope.core.tool.mcp.McpClientWrapper;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.modelcontextprotocol.spec.McpSchema.JsonSchema;
import io.modelcontextprotocol.spec.McpSchema.TextContent;
import io.modelcontextprotocol.spec.McpSchema.Tool;
import io.modelcontextprotocol.spec.McpSchema.ToolAnnotations;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import static com.nageoffer.ai.ragent.agent.labguard.ProbeRig.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

final class ProbeTools {
    static final Map<String, Object> INPUT = Map.of("query", "sample");
    static final Map<String, Object> FIELDS = Map.of("query", Map.of("type", "string", "title", "索引"));
    static final Map<String, Object> SCHEMA = Map.of("type", "object", "properties", FIELDS, "required", List.of("query"));

    private ProbeTools() {
    }

    static boolean masked(RuntimeContext runtime, String name) {
        Object tools = runtime.get(AgentSkillMaskingMiddleware.MASKED_TOOLS_ATTRIBUTE);
        return tools instanceof Set<?> hidden && hidden.contains(name);
    }

    /** AgentTool 本身没有权限回调，故保留 ToolBase 身份和被装饰对象的原始权限策略。 */
    static class Decorator extends ToolBase {
        private final ToolBase delegate;
        final Journal log;
        final List<Map<String, Object>> permissions = new CopyOnWriteArrayList<>();
        final List<ToolCallParam> invocations = new CopyOnWriteArrayList<>();

        Decorator(ToolBase delegate, Journal log) {
            super(copy(delegate));
            this.delegate = delegate;
            this.log = log;
        }

        private static ToolBase.Builder copy(ToolBase tool) {
            var builder = ToolBase.builder().name(tool.getName()).description(tool.getDescription())
                    .inputSchema(tool.getParameters()).readOnly(tool.isReadOnly())
                    .concurrencySafe(tool.isConcurrencySafe()).externalTool(tool.isExternalTool())
                    .stateInjected(tool.isStateInjected());
            return tool.isMcp() ? builder.mcp(tool.getMcpName()) : builder;
        }

        @Override
        public Boolean getStrict() {
            return delegate.getStrict();
        }

        @Override
        public Map<String, Object> getOutputSchema() {
            return delegate.getOutputSchema();
        }

        @Override
        public boolean matchRule(String rule, Map<String, Object> input) {
            return delegate.matchRule(rule, input);
        }

        @Override
        public List<PermissionRule> generateSuggestions(Map<String, Object> input) {
            return delegate.generateSuggestions(input);
        }

        @Override
        public Mono<PermissionDecision> checkPermissions(Map<String, Object> input, PermissionContextState state) {
            return Mono.deferContextual(view -> {
                RuntimeContext runtime = view.get(AgentBase.RUNTIME_CONTEXT_KEY);
                permissions.add(Map.copyOf(input));
                log.add("permission", getName(), task(runtime) + "/" + state.getMode());
                return delegate.checkPermissions(input, state)
                        .doOnNext(d -> log.add("decision", getName(), d.getBehavior().name()));
            });
        }

        @Override
        public Mono<ToolResultBlock> callAsync(ToolCallParam param) {
            invocations.add(param);
            return delegate.callAsync(param);
        }
    }

    /** 只有 MCP 的远端传输是可控替身。绑定、预览分支、权限检查、遮蔽和结果转换均走原类。 */
    static final class Remote {
        static final String NAME = "review";
        final McpToolBinding binding;
        final McpToolProxy original;
        final Decorator decorated;
        final List<Map<String, Object>> previewInputs = new CopyOnWriteArrayList<>();
        final List<Map<String, Object>> businessInputs = new CopyOnWriteArrayList<>();
        final List<String> users = new CopyOnWriteArrayList<>();
        boolean failPreview;

        Remote(Journal log, Boolean hint, boolean configured) {
            var client = mock(McpClientWrapper.class);
            when(client.getName()).thenReturn("offline");
            when(client.callTool(eq(NAME), anyMap(), anyMap())).thenAnswer(inv -> {
                Map<String, Object> fields = Map.copyOf(inv.getArgument(1));
                Map<String, Object> meta = Map.copyOf(inv.getArgument(2));
                return Mono.fromSupplier(() -> {
                    boolean preview = Boolean.TRUE.equals(meta.get(AgentMcpMeta.CONFIRM_PREVIEW_KEY));
                    users.add((String) meta.get(AgentMcpMeta.USER_ID_KEY));
                    (preview ? previewInputs : businessInputs).add(fields);
                    log.add(preview ? "preview" : "business", NAME, preview && failPreview ? "failed" : "ok");
                    String response = preview ? "{\"fields\":[{\"label\":\"范围\",\"value\":\"offline\"}]}" : "accepted";
                    return CallToolResult.builder().content(List.of(new TextContent(response)))
                            .isError(preview && failPreview).build();
                });
            });
            var schema = Tool.builder().name(NAME).description("offline review")
                    .inputSchema(new JsonSchema("object", FIELDS, List.of("query"), false, null, null))
                    .meta(Map.of(AgentMcpMeta.CONFIRM_PREVIEW_KEY, true));
            if (hint != null) {
                schema.annotations(new ToolAnnotations(null, hint, null, null, null, null));
            }
            binding = McpToolBinding.of(NAME, "review", "offline review", configured,
                    new AgentMcpClients.RemoteTool(schema.build(), client));
            original = new McpToolProxy(binding);
            decorated = new Decorator(original, log);
        }

        void assertPending(RuntimeContext ctx) {
            assertThat(binding.needsConfirm()).isTrue();
            assertThat(decorated.permissions).containsExactly(INPUT);
            assertThat(previewInputs).containsExactly(INPUT);
            assertThat(users).containsExactly(ctx.getUserId());
            assertThat(AgentConfirmPreviews.from(ctx).fieldsOf(NAME, INPUT))
                    .singleElement().satisfies(field -> assertThat(field.getValue()).isEqualTo("offline"));
            assertThat(businessInputs).isEmpty();
            assertThat(decorated.invocations).isEmpty();
        }
    }
}
