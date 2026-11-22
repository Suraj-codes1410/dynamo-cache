package com.cache.net.resp;

import com.cache.core.hlc.Clock;
import com.cache.core.hlc.HybridLogicalClock;
import com.cache.core.store.ShardedLocalStore;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;

/**
 * Netty TCP server serving Redis clients via the RESP v2 protocol.
 */
public class RespServer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(RespServer.class);

    private final int requestedPort;
    private final ShardedLocalStore store;
    private final HybridLogicalClock hlc;
    private final Clock clock;

    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;
    private Channel serverChannel;
    private int boundPort;

    public RespServer(int port, ShardedLocalStore store, HybridLogicalClock hlc, Clock clock) {
        this.requestedPort = port;
        this.store = store;
        this.hlc = hlc;
        this.clock = clock;
    }

    public RespServer(int port, ShardedLocalStore store, HybridLogicalClock hlc) {
        this(port, store, hlc, Clock.SYSTEM);
    }

    public synchronized void start() throws InterruptedException {
        bossGroup = new NioEventLoopGroup(1);
        workerGroup = new NioEventLoopGroup();

        ServerBootstrap b = new ServerBootstrap();
        b.group(bossGroup, workerGroup)
                .channel(NioServerSocketChannel.class)
                .option(ChannelOption.SO_BACKLOG, 1024)
                .childOption(ChannelOption.SO_KEEPALIVE, true)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ChannelPipeline p = ch.pipeline();
                        p.addLast("decoder", new RespDecoder());
                        p.addLast("encoder", new RespEncoder());
                        p.addLast("handler", new RespCommandHandler(store, hlc, clock));
                    }
                });

        ChannelFuture future = b.bind(requestedPort).sync();
        this.serverChannel = future.channel();
        this.boundPort = ((InetSocketAddress) serverChannel.localAddress()).getPort();

        log.info("RESP Server started on port {}", boundPort);
    }

    public int getBoundPort() {
        return boundPort;
    }

    @Override
    public synchronized void close() {
        if (serverChannel != null) {
            serverChannel.close();
        }
        if (workerGroup != null) {
            workerGroup.shutdownGracefully();
        }
        if (bossGroup != null) {
            bossGroup.shutdownGracefully();
        }
        log.info("RESP Server stopped");
    }
}
