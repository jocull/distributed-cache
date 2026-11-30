package com.github.jocull.raftcache.bench;

import com.github.jocull.raftcache.core.Message;
import com.github.jocull.raftcache.proto.peer.v1.RaftMessage;
import com.github.jocull.raftcache.transport.PeerCodec;
import com.github.jocull.raftcache.transport.PeerTransport;
import io.netty.bootstrap.Bootstrap;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufInputStream;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.codec.LengthFieldPrepender;
import io.netty.handler.ssl.ClientAuth;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;

import java.io.File;
import java.net.InetSocketAddress;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * The alternative the plan named for the peer transport: raw Netty with length-prefixed
 * frames carrying the same protobuf messages, and the same drop-when-not-writable backpressure.
 * Benchmark only: no Hello, no reconnects.
 */
final class RawNettyTransport implements PeerTransport {
    private final EventLoopGroup group = new NioEventLoopGroup(2);
    private final Channel server;
    private final SslContext clientTls;
    private final Map<String, Channel> peers = new ConcurrentHashMap<>();
    private final Map<String, AtomicBoolean> flushPending = new ConcurrentHashMap<>();
    // Bytes handed to Netty but not yet written, per peer. Writes from outside the event loop
    // are queued as tasks, so Channel.isWritable() can't see them; without this a hot sender
    // queues without bound (the first run of the benchmark queued 100 million writes).
    private final Map<String, AtomicLong> queuedBytes = new ConcurrentHashMap<>();
    private static final long MAX_QUEUED_BYTES = 4L * 1024 * 1024;
    private final int maxFrame;

    /** @param tlsDir a directory with ca.pem and NAME.pem / NAME-key.pem, or null for plaintext */
    RawNettyTransport(String name, File tlsDir, int maxFrame, Consumer<Message> inbound) throws Exception {
        this.maxFrame = maxFrame;
        final SslContext serverTls = tlsDir == null ? null
                : SslContextBuilder.forServer(new File(tlsDir, name + ".pem"), new File(tlsDir, name + "-key.pem"))
                .trustManager(new File(tlsDir, "ca.pem")).clientAuth(ClientAuth.REQUIRE).build();
        this.clientTls = tlsDir == null ? null
                : SslContextBuilder.forClient().keyManager(new File(tlsDir, name + ".pem"), new File(tlsDir, name + "-key.pem"))
                .trustManager(new File(tlsDir, "ca.pem")).build();
        this.server = new ServerBootstrap().group(group).channel(NioServerSocketChannel.class)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        if (serverTls != null) {
                            ch.pipeline().addLast(serverTls.newHandler(ch.alloc()));
                        }
                        ch.pipeline().addLast(new LengthFieldBasedFrameDecoder(maxFrame, 0, 4, 0, 4));
                        ch.pipeline().addLast(new SimpleChannelInboundHandler<ByteBuf>() {
                            @Override
                            protected void channelRead0(ChannelHandlerContext ctx, ByteBuf frame) throws Exception {
                                final RaftMessage wire = RaftMessage.parseFrom(new ByteBufInputStream(frame));
                                inbound.accept(PeerCodec.decode(wire, wire.getFrom(), wire.getTo()));
                            }
                        });
                    }
                })
                .bind(new InetSocketAddress("127.0.0.1", 0)).sync().channel();
    }

    int port() {
        return ((InetSocketAddress) server.localAddress()).getPort();
    }

    @Override
    public void setPeerAddress(String nodeId, String hostPort) {
        final String[] hp = hostPort.split(":");
        try {
            final Channel ch = new Bootstrap().group(group).channel(NioSocketChannel.class)
                    .option(ChannelOption.TCP_NODELAY, true)
                    .handler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(SocketChannel c) {
                            if (clientTls != null) {
                                c.pipeline().addLast(clientTls.newHandler(c.alloc(), hp[0], Integer.parseInt(hp[1])));
                            }
                            c.pipeline().addLast(new LengthFieldPrepender(4));
                        }
                    })
                    .connect(hp[0], Integer.parseInt(hp[1])).sync().channel();
            peers.put(nodeId, ch);
            flushPending.put(nodeId, new AtomicBoolean());
            queuedBytes.put(nodeId, new AtomicLong());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    long dropped;

    @Override
    public void send(Message m) {
        final Channel ch = peers.get(m.to());
        if (ch == null) {
            dropped++;
            return;
        }
        final byte[] bytes = PeerCodec.encode(m).toByteArray();
        if (bytes.length > maxFrame) {
            dropped++;
            return;
        }
        final AtomicLong queued = queuedBytes.get(m.to());
        if (queued.get() > MAX_QUEUED_BYTES) {
            dropped++;
            return;
        }
        queued.addAndGet(bytes.length);
        ch.write(Unpooled.wrappedBuffer(bytes)).addListener(f -> queued.addAndGet(-bytes.length));
        // Coalesce flushes: one per burst, like gRPC's write batching.
        final AtomicBoolean pending = flushPending.get(m.to());
        if (pending.compareAndSet(false, true)) {
            ch.eventLoop().execute(() -> {
                pending.set(false);
                ch.flush();
            });
        }
    }

    @Override
    public void close() {
        peers.values().forEach(Channel::close);
        server.close();
        group.shutdownGracefully(0, 1, java.util.concurrent.TimeUnit.SECONDS);
    }
}
