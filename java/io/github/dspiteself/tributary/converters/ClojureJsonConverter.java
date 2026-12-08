// Copyright 2026 Tyler Tallman
// SPDX-License-Identifier: Apache-2.0

package io.github.dspiteself.tributary.converters;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.connect.storage.ConverterConfig;

/**
 * Reads JSON into Clojure maps and vectors and writes Clojure data as JSON,
 * with clojure.data.json. Unlike {@code org.apache.kafka.connect.json.JsonConverter}
 * it has no schema envelope.
 */
public class ClojureJsonConverter extends ClojureConverter {
    public static final String KEYWORDIZE_KEYS_CONFIG = "json.keywordize.keys";
    public static final String BIGDEC_CONFIG = "json.bigdec";

    private static final ConfigDef CONFIG_DEF = ConverterConfig.newConfigDef()
            .define(KEYWORDIZE_KEYS_CONFIG, Type.BOOLEAN, true, Importance.MEDIUM,
                    "Decode object keys as keywords instead of strings.")
            .define(BIGDEC_CONFIG, Type.BOOLEAN, false, Importance.LOW,
                    "Decode decimal numbers as BigDecimal instead of Double.");

    @Override
    public ConfigDef config() {
        return CONFIG_DEF;
    }

    @Override
    protected String codecFactory() {
        return "json-codec";
    }

    @Override
    protected String formatName() {
        return "JSON";
    }
}
