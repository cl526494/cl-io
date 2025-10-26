package com.cl.se.io.nio;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.LinkedList;
import java.util.Objects;

/**
 * NIO (裸NIO)
 *
 * @author lanchen
 * @version [版本号, 2025/10/1]
 * @see [相关类/方法]
 * @since [产品/模块版本]
 */
public class SocketChannelNIO {

    private static final int SERVER_PORT = 9090;
    private static final int CAPACITY = 4096;

    public static void main(String[] args) throws IOException {

        LinkedList<SocketChannel> clients = new LinkedList<>();

        try (ServerSocketChannel ssc = ServerSocketChannel.open()) {
            ssc.bind(new InetSocketAddress(SERVER_PORT));
            // NO Blocking
            ssc.configureBlocking(false);
            System.out.println("Init server,Start socket listen to port " + SERVER_PORT);

            System.in.read();

            while (true) {
                // NO Blocking
                SocketChannel client = ssc.accept();
                if (Objects.nonNull(client)) {
                    client.configureBlocking(false);
                    int port = client.socket().getPort();
                    System.out.println("New client connected from port " + port);
                    clients.add(client);
                }

                ByteBuffer buffer = ByteBuffer.allocateDirect(CAPACITY);

                for (SocketChannel sc : clients) {
                    int num = sc.read(buffer);
                    if (num > 0) {
                        buffer.flip();
                        byte[] aaa = new byte[buffer.limit()];
                        buffer.get(aaa);
                        String b = new String(aaa);
                        System.out.println(sc.socket().getPort() + " : " + b);
                        buffer.clear();
                    }
                }
            }
        }
    }
}
