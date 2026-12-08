// Copyright 2026 Tyler Tallman
// SPDX-License-Identifier: Apache-2.0

package io.github.dspiteself.tributary.converters;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.connect.storage.ConverterConfig;

/**
 * Reads and writes UTF-8 EDN. By default a tag without a reader decodes to a
 * {@code clojure.lang.TaggedLiteral}, which encodes back unchanged.
 */
public class EdnConverter extends ClojureConverter {
    public static final String READERS_CONFIG = "edn.readers";
    public static final String DATA_READERS_CONFIG = "edn.data.readers";
    public static final String UNKNOWN_TAGS_CONFIG = "edn.unknown.tags";

    private static final ConfigDef CONFIG_DEF = ConverterConfig.newConfigDef()
            .define(READERS_CONFIG, Type.STRING, null, Importance.LOW,
                    "Fully-qualified symbol of a var holding a map of tag symbol to reader fn.")
            .define(DATA_READERS_CONFIG, Type.BOOLEAN, true, Importance.LOW,
                    "Include the readers from data_readers.clj files (*data-readers*).")
            .define(UNKNOWN_TAGS_CONFIG, Type.STRING, "tagged-literal",
                    ConfigDef.ValidString.in("tagged-literal", "error"), Importance.LOW,
                    "What a tag without a reader decodes to: tagged-literal keeps it as a TaggedLiteral,"
                            + " error fails the record.");

    @Override
    public ConfigDef config() {
        return CONFIG_DEF;
    }

    @Override
    protected String codecFactory() {
        return "edn-codec";
    }

    @Override
    protected String formatName() {
        return "EDN";
    }
}
