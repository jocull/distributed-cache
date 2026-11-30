package com.github.jocull.raftcache.conformance;

import com.github.jocull.raftcache.proto.conformance.v1.CloseRequest;
import com.github.jocull.raftcache.proto.conformance.v1.DeleteCall;
import com.github.jocull.raftcache.proto.conformance.v1.DriverGrpc;
import com.github.jocull.raftcache.proto.conformance.v1.GetCall;
import com.github.jocull.raftcache.proto.conformance.v1.OpenRequest;
import com.github.jocull.raftcache.proto.conformance.v1.Outcome;
import com.github.jocull.raftcache.proto.conformance.v1.PutCall;
import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.netty.NettyChannelBuilder;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * The client under test, through its driver: the Java client's in this JVM, or, with
 * {@code -Dconformance.driver="command"}, another client's driver started as a process.
 */
final class DriverConnection implements AutoCloseable {
    private final Server inProcess;
    private final Process process;
    private final ManagedChannel channel;
    private final DriverGrpc.DriverBlockingStub stub;

    private DriverConnection(Server inProcess, Process process, int port) {
        this.inProcess = inProcess;
        this.process = process;
        this.channel = NettyChannelBuilder.forAddress("127.0.0.1", port).usePlaintext().build();
        this.stub = DriverGrpc.newBlockingStub(channel);
    }

    static DriverConnection start() throws IOException {
        final String command = System.getProperty("conformance.driver", "").trim();
        if (command.isEmpty()) {
            final Server s = JavaDriver.start();
            return new DriverConnection(s, null, s.getPort());
        }
        final Process p = new ProcessBuilder("sh", "-c", command).redirectError(ProcessBuilder.Redirect.INHERIT).start();
        final BufferedReader out = new BufferedReader(new InputStreamReader(p.getInputStream(), StandardCharsets.UTF_8));
        String line;
        while ((line = out.readLine()) != null) {
            if (line.startsWith("DRIVER_PORT=")) {
                final DriverConnection d = new DriverConnection(null, p, Integer.parseInt(line.substring(12).trim()));
                final Thread drain = new Thread(() -> {
                    try {
                        while (out.readLine() != null) {
                            // keep the driver's output flowing
                        }
                    } catch (IOException ignored) {
                        // exited
                    }
                }, "driver-stdout");
                drain.setDaemon(true);
                drain.start();
                return d;
            }
        }
        throw new IOException("the driver exited without printing DRIVER_PORT=: " + command);
    }

    /** A client instance of the client under test. */
    final class Client implements AutoCloseable {
        final String id;

        private Client(String id) {
            this.id = id;
        }

        private DriverGrpc.DriverBlockingStub call() {
            return stub.withDeadlineAfter(120, TimeUnit.SECONDS);
        }

        Outcome get(String key) {
            return call().get(GetCall.newBuilder().setClientId(id).setKey(key).build());
        }

        Outcome put(String key, String value) {
            return put(PutCall.newBuilder().setKey(key).setValue(ByteString.copyFromUtf8(value)));
        }

        Outcome put(PutCall.Builder call) {
            return call().put(call.setClientId(id).build());
        }

        Outcome delete(String key) {
            return call().delete(DeleteCall.newBuilder().setClientId(id).setKey(key).build());
        }

        Outcome delete(String key, long ifVersion) {
            return call().delete(DeleteCall.newBuilder().setClientId(id).setKey(key).setIfVersion(ifVersion).build());
        }

        @Override
        public void close() {
            call().close(CloseRequest.newBuilder().setClientId(id).build());
        }
    }

    Client open(List<String> seeds, long attemptTimeoutMs, long requestTimeoutMs, int maxSessions) {
        return new Client(stub.withDeadlineAfter(30, TimeUnit.SECONDS).open(OpenRequest.newBuilder().addAllSeeds(seeds)
                .setAttemptTimeoutMs(attemptTimeoutMs).setRequestTimeoutMs(requestTimeoutMs).setMaxSessions(maxSessions)
                .build()).getClientId());
    }

    Client open(List<String> seeds) {
        return open(seeds, 0, 0, 0);
    }

    @Override
    public void close() {
        channel.shutdownNow();
        if (inProcess != null) {
            inProcess.shutdownNow();
        }
        if (process != null) {
            try {
                process.getOutputStream().close();
                if (!process.waitFor(5, TimeUnit.SECONDS)) {
                    process.destroyForcibly();
                }
            } catch (IOException | InterruptedException e) {
                process.destroyForcibly();
            }
        }
    }
}
