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

package com.nageoffer.ai.ragent.rag.labguard.config;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

/**
 * Phase 0 仅注册配置。任何入口与副作用均留给相应阶段单独接线。
 */
@Getter
@Component
@ConfigurationProperties(prefix = "labguard")
public final class LabGuardProperties {

    private final Feature taskMemory = new Feature();
    private final Feature wiki = new Feature();
    private final Feature fastSlowCompact = new Feature();
    private final Feature batchBarrier = new Feature();
    private final Feature evidenceVerifier = new Feature();

    @Getter
    @Setter
    public static final class Feature {
        private boolean enabled = false;
    }
}
