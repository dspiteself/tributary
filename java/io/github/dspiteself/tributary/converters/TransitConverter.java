// Copyright 2026 Tyler Tallman
// SPDX-License-Identifier: Apache-2.0

package io.github.dspiteself.tributary.converters;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.connect.storage.ConverterConfig;

/**
 * Reads and writes Transit (json, json-verbose or msgpack) with transit-clj.
 */
public class TransitConverter extends ClojureConverter {
    public static final String FORMAT_CONFIG = "transit.format";
    public static final String READ_HANDLERS_CONFIG = "transit.read.handlers";
    public static final String WRITE_HANDLERS_CONFIG = "transit.write.handlers";

    private static final ConfigDef CONFIG_DEF = ConverterConfig.newConfigDef()
            .define(FORMAT_CONFIG, Type.STRING, "json",
                    ConfigDef.ValidString.in("json", "json-verbose", "msgpack"), Importance.MEDIUM,
                    "Transit format: json, json-verbose or msgpack.")
            .define(READ_HANDLERS_CONFIG, Type.STRING, null, Importance.LOW,
                    "Fully-qualified symbol of a var holding a map of tag to transit read handler.")
            .define(WRITE_HANDLERS_CONFIG, Type.STRING, null, Importance.LOW,
                    "Fully-qualified symbol of a var holding a map of class to transit write handler.");

    @Override
    public ConfigDef config() {
        return CONFIG_DEF;
    }

    @Override
    protected String codecFactory() {
        return "transit-codec";
    }

    @Override
    protected String formatName() {
        return "Transit";
    }
}
