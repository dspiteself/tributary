// Copyright 2026 Tyler Tallman
// SPDX-License-Identifier: Apache-2.0

package io.github.dspiteself.tributary;

import clojure.java.api.Clojure;
import clojure.lang.IFn;
import clojure.lang.IPersistentCollection;
import clojure.lang.Named;
import clojure.lang.Symbol;
import clojure.lang.Var;
import io.github.dspiteself.delegating.Factory;
import io.github.dspiteself.delegating.FactoryResolver;
import org.apache.kafka.connect.errors.ConnectException;

/**
 * Resolves Clojure vars for the delegating plugins: a fully-qualified symbol
 * such as {@code my.connectors.audit/connector}, naming a var that holds a fn
 * of {@code [props existing]}.
 *
 * <p>Clojure is loaded on the first {@link #resolve}, never when the worker
 * creates this resolver, so plugin scanning stays cheap.
 */
public final class VarFactoryResolver implements FactoryResolver {
    /** Qualified symbols always contain a slash, and class names never do. */
    @Override
    public boolean claims(String name) {
        int slash = name.indexOf('/');
        return slash > 0 && slash < name.length() - 1;
    }

    @Override
    public Factory resolve(String name) {
        Object resolved;
        try {
            resolved = Clojure.var("clojure.core", "requiring-resolve").invoke(Symbol.intern(name));
        } catch (Exception e) {
            // e.g. FileNotFoundException for a missing namespace, thrown undeclared
            throw new ConnectException("Cannot load factory " + name + ": " + e.getMessage(), e);
        }
        if (!(resolved instanceof Var)) {
            throw new ConnectException("Factory var " + name + " not found");
        }
        Var factory = (Var) resolved;
        Object value = factory.deref();
        // Maps, sets, vectors, keywords and symbols are IFns but not factories
        if (!(value instanceof IFn) || value instanceof IPersistentCollection || value instanceof Named) {
            throw new ConnectException("Factory var " + name + " holds "
                    + (value == null ? "nil" : "a " + value.getClass().getName())
                    + "; it must hold a fn of [props existing]");
        }
        // Calls through the var, so redefining it at a REPL takes effect
        return (props, existing) -> factory.invoke(props, existing);
    }
}
