package com.cl.se.io.rpc;

import io.netty.bootstrap.Bootstrap;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.ByteToMessageDecoder;
import lombok.Data;
import lombok.experimental.Accessors;
import lombok.extern.slf4j.Slf4j;
import org.junit.Test;

import java.io.*;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

/**
 * RPC 单元测试
 *
 * @author lanchen
 * @version [版本号, 2025/10/4]
 * @see [相关类/方法]
 * @since [产品/模块版本]
 */
@Slf4j
public class RpcTest {

    public void initServer() {
        Provider provider = new Provider();
        Dispatcher dis = new Dispatcher();
        dis.register(MyOperation.class.getName(), provider);
        NioEventLoopGroup boss = new NioEventLoopGroup(1);
        // NioEventLoopGroup worker =  boss;

        ServerBootstrap sbs = new ServerBootstrap();
        ChannelFuture bind = sbs.group(boss)
                .channel(NioServerSocketChannel.class)
                .childHandler(new ChannelInitializer<NioSocketChannel>() {
                    @Override
                    protected void initChannel(NioSocketChannel ch) {
                        log.info("server accept client {}", ch.remoteAddress().getPort());
                        ChannelPipeline p = ch.pipeline();
                        p.addLast(new MyByteToMessageDecoder());
                        p.addLast(new MyDispatchHandler(dis));
                    }
                }).bind(new InetSocketAddress("localhost", 9090));

        try {
            bind.sync().channel().closeFuture().sync();
        } catch (InterruptedException e) {
            log.info("Create server # Bind failure because of {}", e.getMessage(), e);
        }
    }

    @Test
    public void testClient() throws InterruptedException, IOException {

        new Thread(this::initServer).start();
        Thread.sleep(1000);

        MyOperation myOperation = proxyOperation(MyOperation.class);
        String responseString = myOperation.add("hello world");
        log.info("RPC # execute {} ## responseString: {}", myOperation.getClass().getName(), responseString);

        System.in.read();
    }

    @SuppressWarnings("unchecked")
    private <T> T proxyOperation(Class<T> clz) {
        // 创建一个代理对象
        return (T) Proxy.newProxyInstance(clz.getClassLoader(), new Class[]{clz}, (proxy, method, args) -> {
            // 构建协议指定的请求头和请求体
            MyContent content = createContent(clz, method, args);
            byte[] contentByte = Util.serialize(content);
            MyHeader header = createHeader(contentByte);
            byte[] headerByte = Util.serialize(header);
            log.info("CreateProxy # create header ## length: {}", headerByte.length);

            // 获取连接
            ClientFactory simpleFactory = ClientFactory.getSimpleFactory();
            NioSocketChannel sc = simpleFactory.getClient(new InetSocketAddress("localhost", 9090));

            ByteBuf byteBuf = PooledByteBufAllocator.DEFAULT.directBuffer(contentByte.length + headerByte.length);
            long id = header.getRequestID();
            CompletableFuture<String> respFuture = new CompletableFuture<>();
            ResponseMappingCallback.addCallBack(id, respFuture);
            byteBuf.writeBytes(headerByte);
            byteBuf.writeBytes(contentByte);
            ChannelFuture channelFuture = sc.writeAndFlush(byteBuf);
            channelFuture.sync();
            return respFuture.get();
        });
    }

    private MyHeader createHeader(byte[] contentByte) {
        MyHeader header = new MyHeader();
        int size = contentByte.length;
        int f = 0x14141414;
        long requestID = Math.abs(UUID.randomUUID().getLeastSignificantBits());
        // 0x14  0001 0100
        header.setFlag(f);
        header.setDataLen(size);
        header.setRequestID(requestID);
        return header;
    }

    private MyContent createContent(Class<?> clz, Method method, Object[] args) {
        String name = clz.getName();
        String methodName = method.getName();
        Class<?>[] parameterTypes = method.getParameterTypes();
        MyContent content = new MyContent();
        content.setArgs(args);
        content.setName(name);
        content.setMethodName(methodName);
        content.setParameterTypes(parameterTypes);
        return content;
    }
}

interface MyOperation {
    String add(String content);
}

class Provider implements MyOperation {
    @Override
    public String add(String content) {
        return "server resp: " + content;
    }
}

@Data
class MyContent implements Serializable {
    String name;
    String methodName;
    Class<?>[] parameterTypes;
    Object[] args;
    String res;
}

@Data
class MyHeader implements Serializable {
    int flag;  //32bit可以设置很多信息。。。
    long requestID;
    long dataLen;
}

@Data
@Accessors(chain = true)
class ProtocolPackage {
    private MyHeader header;
    private MyContent content;

    public static ProtocolPackage createDefault(MyHeader header, MyContent content) {
        return new ProtocolPackage().setHeader(header).setContent(content);
    }
}

class Util {

    private Util() {

    }

    public static byte[] serialize(Object content) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ObjectOutputStream oout = new ObjectOutputStream(out);
        oout.writeObject(content);
        return out.toByteArray();
    }

    public static Object deserialize(byte[] bytes) throws IOException, ClassNotFoundException {
        ByteArrayInputStream out = new ByteArrayInputStream(bytes);
        ObjectInputStream ois = new ObjectInputStream(out);
        return ois.readObject();
    }
}

@Data
@Slf4j
class ClientFactory {

    private static final ClientFactory SIMPLE_FACTORY;

    private static final ConcurrentHashMap<InetSocketAddress, ClientPool> CLIENT_POOL_BY_ADDRESS_MAP = new ConcurrentHashMap<>();

    private static final Random RANDOM = new Random();

    private static final int DEFAULT_POOL_SIZE = 1;

    private NioEventLoopGroup clientWorker;

    static {
        SIMPLE_FACTORY = new ClientFactory();
    }

    private ClientFactory() {
    }

    public static ClientFactory getSimpleFactory() {
        return SIMPLE_FACTORY;
    }

    public synchronized NioSocketChannel getClient(InetSocketAddress address) {

        ClientPool clientPool = CLIENT_POOL_BY_ADDRESS_MAP.get(address);
        if (clientPool == null) {
            CLIENT_POOL_BY_ADDRESS_MAP.putIfAbsent(address, new ClientPool(DEFAULT_POOL_SIZE));
            clientPool = CLIENT_POOL_BY_ADDRESS_MAP.get(address);
        }

        int i = RANDOM.nextInt(DEFAULT_POOL_SIZE);

        if (clientPool.clients[i] != null && clientPool.clients[i].isActive()) {
            return clientPool.clients[i];
        }

        synchronized (clientPool.lock[i]) {
            return clientPool.clients[i] = createClient(address);
        }

    }

    private NioSocketChannel createClient(InetSocketAddress address) {

        clientWorker = new NioEventLoopGroup(1);
        Bootstrap bs = new Bootstrap();
        ChannelFuture cf = bs.group(clientWorker)
                .channel(NioSocketChannel.class)
                .handler(new ChannelInitializer<NioSocketChannel>() {
                    @Override
                    protected void initChannel(NioSocketChannel ch) {
                        ChannelPipeline p = ch.pipeline();
                        p.addLast(new MyByteToMessageDecoder());
                        p.addLast(new ResponseHandler());
                    }
                }).connect(address);
        try {
            return (NioSocketChannel) cf.sync().channel();
        } catch (InterruptedException e) {
            log.error("ClientFactory # create client failure because of {}", e.getMessage(), e);
        }
        return null;
    }
}

class ClientPool {
    NioSocketChannel[] clients;
    Object[] lock;

    ClientPool(int size) {
        // init 连接都是空的
        clients = new NioSocketChannel[size];
        // 锁是可以初始化的
        lock = new Object[size];
        for (int i = 0; i < size; i++) {
            lock[i] = new Object();
        }

    }
}

class ResponseMappingCallback {
    private static final ConcurrentHashMap<Long, CompletableFuture> FUTURE_CONCURRENT_HASH_MAP = new ConcurrentHashMap<>();

    public static void addCallBack(long requestID, CompletableFuture cb) {
        FUTURE_CONCURRENT_HASH_MAP.putIfAbsent(requestID, cb);
    }

    public static void runCallBack(ProtocolPackage msg) {
        CompletableFuture cf = FUTURE_CONCURRENT_HASH_MAP.get(msg.getHeader().getRequestID());
        cf.complete(msg.getContent().getRes());
        removeCB(msg.getHeader().getRequestID());
    }

    private static void removeCB(long requestID) {
        FUTURE_CONCURRENT_HASH_MAP.remove(requestID);
    }

}

class ResponseHandler extends ChannelInboundHandlerAdapter {
    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
        ProtocolPackage protocolPackage = (ProtocolPackage) msg;
        ResponseMappingCallback.runCallBack(protocolPackage);
    }
}


@Slf4j
class MyByteToMessageDecoder extends ByteToMessageDecoder {

    private static final int HEADER_LENGTH = 97;

    /**
     * 解帧,网络层 多路复用 存在 半包/粘包,需要在协议层进行解帧
     * <功能详细描述>
     *
     * @param ctx ctx
     * @param in  byteBuf
     * @param out 结构化对象
     * @author lanchen
     * @since 2025/10/5 13:32
     */
    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) throws IOException, ClassNotFoundException {

        while (in.readableBytes() >= HEADER_LENGTH) {
            // 可读字节
            byte[] bytes = new byte[HEADER_LENGTH];
            // 读取请求头 暂不移动指针,可能是半包
            in.getBytes(in.readerIndex(), bytes);
            MyHeader header = (MyHeader) Util.deserialize(bytes);

            if (in.readableBytes() >= header.dataLen) {
                // 移动指针
                in.readBytes(HEADER_LENGTH);
                byte[] contentByte = new byte[((int) header.dataLen)];
                in.readBytes(contentByte);
                MyContent content = (MyContent) Util.deserialize(contentByte);
                // 判断 header 类型,协议 flag 记录类型 请求、响应
                // int flag = header.getFlag();
                // 封包
                out.add(ProtocolPackage.createDefault(header, content));
            } else {
                break;
            }

        }
    }
}

class Dispatcher {
    public static ConcurrentHashMap<String, Object> invokeMap = new ConcurrentHashMap<>();

    public void register(String k, Object obj) {
        invokeMap.put(k, obj);
    }

    public Object get(String k) {
        return invokeMap.get(k);
    }
}

@Slf4j
class MyDispatchHandler extends ChannelInboundHandlerAdapter {

    private Dispatcher dispatcher;

    public MyDispatchHandler(Dispatcher dispatcher) {
        this.dispatcher = dispatcher;
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
        ProtocolPackage protocolPackage = (ProtocolPackage) msg;
        MyContent srcContent = protocolPackage.getContent();
        MyHeader srcHeader = protocolPackage.getHeader();
        String serviceName = srcContent.getName();
        String method = srcContent.getMethodName();
        Object c = dispatcher.get(serviceName);
        Class<?> clazz = c.getClass();
        Object resp = null;
        try {
            Method m = clazz.getMethod(method, srcContent.getParameterTypes());
            resp = m.invoke(c, srcContent.getArgs());
        } catch (Exception e) {
            log.error("MyDispatchHandler # invoker method failure because of {}", e.getMessage(), e);
        }

        MyContent tarContent = new MyContent();
        tarContent.setRes((String) resp);

        byte[] contentByte = Util.serialize(tarContent);

        MyHeader tarHeader = new MyHeader();
        tarHeader.setRequestID(srcHeader.getRequestID());
        tarHeader.setFlag(0x14141424);
        tarHeader.setDataLen(contentByte.length);
        byte[] headerByte = Util.serialize(tarHeader);
        ByteBuf byteBuf = PooledByteBufAllocator.DEFAULT.directBuffer(headerByte.length + contentByte.length);
        byteBuf.writeBytes(headerByte);
        byteBuf.writeBytes(contentByte);
        ctx.writeAndFlush(byteBuf);
    }
}

