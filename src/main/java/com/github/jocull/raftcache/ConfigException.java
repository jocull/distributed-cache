package com.github.jocull.raftcache;

/**
 * A config-parse failure on the {@link NodeMain} exit-2 surface (REMOTE-CLIENT-D §2 D2):
 * the message is the usage line to emit on stderr, and it is thrown BEFORE anything is
 * bound (no sockets, no threads).
 *
 * <p>Checked so {@link NodeConfig#parse(java.util.List)} and {@link NodeMain#parse}
 * declare it, and {@link NodeMain#main(String[])} maps it to {@code System.exit(2)}.
 */
public class ConfigException extends Exception {

    public ConfigException(String message) {
        super(message);
    }
}
