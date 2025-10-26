package com.cl.se.io.netty;

import io.netty.bootstrap.Bootstrap;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.util.CharsetUtil;
import lombok.extern.slf4j.Slf4j;
import org.junit.Test;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

import java.net.InetSocketAddress;

/**
 * netty 单元测试
 * @author lanchen
 * @version [版本号, 2025/10/4]
 * @see [相关类/方法]
 * @since [产品/模块版本]
 */
@Slf4j
public class NettyTest {

    private static final String DEFAULT_HOST_NAME = "localhost";

    private static final int DEFAULT_PORT = 9090;

    /**
     * 客户端
     * <功能详细描述>
     *
     * @author lanchen
     * @since 2025/10/4 12:52
     */
    @Test
    public void testClient() throws InterruptedException {

        NioEventLoopGroup thread = new NioEventLoopGroup(1);

        NioSocketChannel client = new NioSocketChannel();
        thread.register(client);

        ChannelPipeline cp = client.pipeline();
        cp.addLast(new MyInHandler());

        ChannelFuture connect = client.connect(new InetSocketAddress(DEFAULT_HOST_NAME, DEFAULT_PORT));
        ChannelFuture sync = connect.sync();

        ByteBuf buf = Unpooled.copiedBuffer("hello server".getBytes());
        ChannelFuture send = client.writeAndFlush(buf);
        send.sync();

        sync.channel().closeFuture().sync();
        log.info("Client over");
    }

    /**
     * 服务端
     * <功能详细描述>
     *
     * @author lanchen
     * @since 2025/10/4 12:52
     */
    @Test
    public void testServer() throws InterruptedException {
        NioEventLoopGroup eventLoopGroup = new NioEventLoopGroup(1);
        NioServerSocketChannel serverSocketChannel = new NioServerSocketChannel();
        eventLoopGroup.register(serverSocketChannel);

        ChannelPipeline cp = serverSocketChannel.pipeline();
        cp.addLast(new MyAcceptHandler(eventLoopGroup, new MyInHandler()));

        ChannelFuture bindFuture = serverSocketChannel.bind(new InetSocketAddress(DEFAULT_PORT));
        bindFuture.channel().closeFuture().sync();
    }

    /**
     * netty 客户端
     * 使用 netty 提供语法创建客户端
     *
     * @author lanchen
     * @since 2025/10/4 19:37
     */
    @Test
    public void testNettyClient() throws InterruptedException {

        NioEventLoopGroup eventLoopGroup = new NioEventLoopGroup(1);

        Bootstrap bs = new Bootstrap();
        ChannelFuture cf = bs.group(eventLoopGroup)
                .channel(NioSocketChannel.class)
                .handler(new ChannelInitializer<NioSocketChannel>() {
                    @Override
                    protected void initChannel(NioSocketChannel ch) {
                        ChannelPipeline pipeline = ch.pipeline();
                        pipeline.addLast(new MyInHandler());
                    }
                }).connect(DEFAULT_HOST_NAME, DEFAULT_PORT);

        cf.sync().channel().closeFuture().sync();

    }

    /**
     * netty 服务端
     * 使用 netty 语法构建服务端
     *
     * @author lanchen
     * @since 2025/10/4 19:51
     */
    @Test
    public void testNettyServer() throws InterruptedException {
        NioEventLoopGroup eventLoopGroup = new NioEventLoopGroup(3);
        ServerBootstrap sbs = new ServerBootstrap();

        ChannelFuture cf = sbs.group(eventLoopGroup)
                .channel(NioServerSocketChannel.class)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ChannelPipeline pipeline = ch.pipeline();
                        pipeline.addLast(new MyInHandler());
                    }
                }).bind(DEFAULT_HOST_NAME, DEFAULT_PORT);

        cf.sync().channel().closeFuture().sync();
    }

}

/**
 * <一句话功能描述>
 * <功能详细描述>
 *
 * @author lanchen
 * @version [版本号,2025/10/4]
 * @see [相关类/方法]
 * @since [产品/模块版本]
 */
@Slf4j
class MyInHandler extends ChannelInboundHandlerAdapter {

    @Override
    public void channelRegistered(ChannelHandlerContext ctx) {
        log.info("Client register");
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) {
        log.info("Client active");
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) {
        ByteBuf buf = (ByteBuf) msg;
//        CharSequence str = buf.readCharSequence(buf.readableBytes(), CharsetUtil.UTF_8);
        CharSequence str = buf.getCharSequence(0, buf.readableBytes(), CharsetUtil.UTF_8);
        log.info("MyInHandler # Do read ## message: {}", str);
        ctx.writeAndFlush(buf);
    }
}

/**
 * <一句话功能描述>
 * <功能详细描述>x
 *
 * @author lanchen
 * @version [版本号,2025/10/4]
 * @see [相关类/方法]
 * @since [产品/模块版本]
 */
@Slf4j
class MyAcceptHandler extends ChannelInboundHandlerAdapter {
    private final EventLoopGroup selector;
    private final ChannelHandler handler;

    public MyAcceptHandler(EventLoopGroup eventLoopGroup, ChannelHandler myInHandler) {
        this.selector = eventLoopGroup;
        this.handler = myInHandler;
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) {
        SocketChannel socketChannel = (SocketChannel) msg;
        selector.register(socketChannel);
        ChannelPipeline cp = socketChannel.pipeline();
        cp.addLast(handler);
    }
}
