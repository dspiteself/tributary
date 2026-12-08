// Copyright 2026 Tyler Tallman
// SPDX-License-Identifier: Apache-2.0

package io.github.dspiteself.tributary.converters;

import clojure.java.api.Clojure;
import clojure.lang.IFn;
import clojure.lang.Keyword;
import clojure.lang.Symbol;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.components.Versioned;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.storage.Converter;
import org.apache.kafka.connect.storage.ConverterConfig;
import org.apache.kafka.connect.storage.ConverterType;
import org.apache.kafka.connect.storage.HeaderConverter;

import java.util.HashMap;
import java.util.Map;

/**
 * Converts between record bytes and schemaless Clojure data, for keys, values
 * and headers.
 *
 * <p>Each subclass names a Clojure codec factory. {@link #configure(Map)}
 * calls it with the parsed converter config and keeps the codec it returns.
 * Clojure is not loaded until then, so the plugin scanner can instantiate
 * these classes cheaply.
 *
 * <p>Decoded values have no Connect schema. A null or empty payload decodes to
 * {@link SchemaAndValue#NULL}, so tombstones pass through. Encoding accepts
 * Clojure data only: a {@link Struct} must be converted explicitly first, with
 * {@code tributary.data/struct->map}.
 */
public abstract class ClojureConverter implements Converter, HeaderConverter, Versioned {
    private static final String CONVERTERS_NS = "tributary.converters";

    private IFn decode;
    private IFn encode;

    /** Name of the codec factory fn in {@code tributary.converters}. */
    protected abstract String codecFactory();

    /** Format name used in error messages. */
    protected abstract String formatName();

    @Override
    public abstract ConfigDef config();

    @Override
    public String version() {
        Package pkg = getClass().getPackage();
        String version = pkg == null ? null : pkg.getImplementationVersion();
        return version == null ? "unknown" : version;
    }

    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {
        Map<String, Object> conf = new HashMap<>(configs);
        conf.put(ConverterConfig.TYPE_CONFIG,
                isKey ? ConverterType.KEY.getName() : ConverterType.VALUE.getName());
        configure(conf);
    }

    @Override
    public void configure(Map<String, ?> configs) {
        Map<String, ?> values = new Config(config(), configs).values();
        IFn requiringResolve = Clojure.var("clojure.core", "requiring-resolve");
        IFn factory = (IFn) requiringResolve.invoke(Symbol.intern(CONVERTERS_NS, codecFactory()));
        Map<?, ?> codec = (Map<?, ?>) factory.invoke(values);
        decode = (IFn) codec.get(Keyword.intern("decode"));
        encode = (IFn) codec.get(Keyword.intern("encode"));
    }

    @Override
    public byte[] fromConnectData(String topic, Schema schema, Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof Struct) {
            throw new DataException(formatName() + " converter writes Clojure data only; got a Struct for topic "
                    + topic + ". Convert it first with tributary.data/struct->map.");
        }
        try {
            return (byte[]) encode.invoke(value);
        } catch (RuntimeException e) {
            throw new DataException("Failed to serialize " + formatName() + " for topic " + topic, e);
        }
    }

    @Override
    public SchemaAndValue toConnectData(String topic, byte[] value) {
        if (value == null || value.length == 0) {
            return SchemaAndValue.NULL;
        }
        try {
            return new SchemaAndValue(null, decode.invoke(value));
        } catch (RuntimeException e) {
            throw new DataException("Failed to deserialize " + formatName() + " from topic " + topic, e);
        }
    }

    @Override
    public byte[] fromConnectHeader(String topic, String headerKey, Schema schema, Object value) {
        return fromConnectData(topic, schema, value);
    }

    @Override
    public SchemaAndValue toConnectHeader(String topic, String headerKey, byte[] value) {
        return toConnectData(topic, value);
    }

    @Override
    public void close() {
    }

    private static final class Config extends ConverterConfig {
        Config(ConfigDef configDef, Map<String, ?> props) {
            super(configDef, props);
        }
    }
}
