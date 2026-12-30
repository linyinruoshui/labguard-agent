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

package com.nageoffer.ai.ragent.agent.trace;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.nageoffer.ai.ragent.rag.config.InputGuardProperties;
import io.agentscope.core.ReActAgent;
import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.instrumentation.reactor.v3_1.ContextPropagationOperator;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import org.slf4j.LoggerFactory;

import java.util.Collection;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/** 同包访问已有追踪配置。仅把 Span 送入当前测试的内存，关闭时恢复全局钩子。 */
public final class LabGuardTraceCapture implements AutoCloseable {
    public enum Mode {
        OFF, METADATA, CONTENT
    }

    private final Logger root = (Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME);
    private final ListAppender<ILoggingEvent> logs = new ListAppender<>();
    private final List<SpanData> spans = new CopyOnWriteArrayList<>();
    private final ContextPropagationOperator hook = ContextPropagationOperator.builder().build();
    private final SdkTracerProvider provider;
    private final AgentTraceSerializer serializer;
    private final Mode mode;

    public LabGuardTraceCapture(Mode mode) {
        this.mode = mode;
        GlobalOpenTelemetry.resetForTest();
        provider = SdkTracerProvider.builder()
                .addSpanProcessor(new AgentIdentitySpanProcessor())
                .addSpanProcessor(SimpleSpanProcessor.create(new Sink(spans))).build();
        GlobalOpenTelemetry.set(OpenTelemetrySdk.builder().setTracerProvider(provider).build());
        hook.registerOnEachOperator();
        serializer = new AgentTraceSerializer(32_768, 131_072, mode == Mode.CONTENT);
        AgentToolBodyTracer.configure(mode == Mode.OFF ? null : serializer);
        logs.start();
        root.addAppender(logs);
    }

    public ReActAgent.Builder install(ReActAgent.Builder builder) {
        if (mode == Mode.OFF) {
            return builder;
        }
        var tracer = provider.get("probe");
        return builder.middleware(new RagentOtelTracingMiddleware(tracer))
                .middleware(new AgentTraceEnrichmentMiddleware(tracer, serializer, InputGuardProperties.Type.LLM));
    }

    public List<SpanData> bodies() {
        return spans.stream().filter(s -> s.getName().startsWith("execute_tool ")).toList();
    }

    public boolean contains(String marker) {
        return spans.stream().anyMatch(s -> s.getAttributes().asMap().toString().contains(marker)
                || s.getEvents().toString().contains(marker) || s.getStatus().getDescription().contains(marker));
    }

    public boolean logged(String marker) {
        return logs.list.stream().anyMatch(e -> e.getFormattedMessage().contains(marker)
                || (e.getThrowableProxy() != null && String.valueOf(e.getThrowableProxy().getMessage()).contains(marker)));
    }

    public String callId(SpanData span) {
        return span.getAttributes().get(GenAiAttributes.TOOL_CALL_ID);
    }

    public boolean hasParentBatch(SpanData tool) {
        return spans.stream().anyMatch(s -> "tool_batch".equals(s.getName())
                && s.getSpanId().equals(tool.getParentSpanId()) && s.getTraceId().equals(tool.getTraceId()));
    }

    @Override
    public void close() {
        root.detachAppender(logs);
        logs.stop();
        AgentToolBodyTracer.configure(null);
        hook.resetOnEachOperator();
        provider.close();
        GlobalOpenTelemetry.resetForTest();
    }

    private record Sink(List<SpanData> sink) implements SpanExporter {
        @Override
        public CompletableResultCode export(Collection<SpanData> batch) {
            sink.addAll(batch);
            return CompletableResultCode.ofSuccess();
        }

        @Override
        public CompletableResultCode flush() {
            return CompletableResultCode.ofSuccess();
        }

        @Override
        public CompletableResultCode shutdown() {
            return CompletableResultCode.ofSuccess();
        }
    }
}
