// Copyright 2026 Tyler Tallman
// SPDX-License-Identifier: Apache-2.0

package examples;

import io.github.dspiteself.delegating.DelegatingSinkConnector;

/** The echo sink as a named plugin, with its own config documentation. */
public final class EchoSinkConnector extends DelegatingSinkConnector {
    public EchoSinkConnector() {
        super("examples.echo-sink/connector");
    }
}
