package com.cl.se.io.reactor;

import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.*;
import java.util.Iterator;
import java.util.Set;
import java.util.concurrent.LinkedBlockingDeque;

/**
 * 工作线程
 * 用于轮询执行事件
 *
 * @author lanchen
 * @version [版本号, 2025/10/3]
 * @see [相关类/方法]
 * @since [产品/模块版本]
 */
@Slf4j
@Getter
public class WorkerRunnable implements Runnable {

    private Selector selector;

    private final LinkedBlockingDeque<Channel> lbq = new LinkedBlockingDeque<>();

    private EventLoopGroup wtg;

    public WorkerRunnable(EventLoopGroup wtg) {
        try {
            selector = Selector.open();
            this.wtg = wtg;
        } catch (IOException e) {
            log.info("Init Selector failure because of {}", e.getMessage(), e);
        }
    }

    public void addChancel(Channel channel) {
        lbq.add(channel);
    }

    @SuppressWarnings("InfiniteLoopStatement")
    @Override
    public void run() {
        log.info("Thread start");
        while (true) {
            try {
                this.eventHandler();
                this.taskHandler();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                log.info("Execute event failure because of {}", e.getMessage(), e);
            }
        }
    }

    private void eventHandler() throws IOException {
        // selector.select() 会在 JVM 层调用 epoll_wait()，
        // 并将内核返回的就绪 fd 转换为 Java 层的 SelectionKey 集合。
        int select = selector.select();
        if (select > 0) {
            // 注意：selectedKeys() 属于 JVM 层持久化集合，不对应内核的 ready list。
            Set<SelectionKey> selectionKeys = selector.selectedKeys();
            Iterator<SelectionKey> iterator = selectionKeys.iterator();
            while (iterator.hasNext()) {
                SelectionKey selectionKey = iterator.next();
                // 移除已执行事件
                iterator.remove();
                // accept 事件
                if (selectionKey.isAcceptable()) {
                    this.acceptHandler(selectionKey);
                } else if (selectionKey.isReadable()) {
                    this.readHandler(selectionKey);
                } else if (selectionKey.isWritable()){
                    // ignored
                    // 事件风暴
                }
            }
        }
    }

    private void taskHandler() throws InterruptedException, IOException {
        if (!lbq.isEmpty()) {
            Channel channel = lbq.take();
            if (channel instanceof ServerSocketChannel) {
                ServerSocketChannel serverSocketChannel = (ServerSocketChannel) channel;
                serverSocketChannel.register(selector, SelectionKey.OP_ACCEPT);
                log.info("Register server {}", serverSocketChannel.socket().getLocalPort());
            } else {
                SocketChannel client = (SocketChannel) channel;
                client.configureBlocking(false);
                ByteBuffer buffer = ByteBuffer.allocate(8192);
                client.register(selector, SelectionKey.OP_READ, buffer);
                log.info("Register client {}", client.socket().getPort());
            }
        }
    }

    private void readHandler(SelectionKey selectedKey) {
        log.info("Read event handler");
        ByteBuffer buffer = (ByteBuffer) selectedKey.attachment();
        try {
            SocketChannel client = (SocketChannel) selectedKey.channel();
            buffer.clear();
            while (true) {
                int num = client.read(buffer);
                if (num > 0) {
                    buffer.flip();
                    while (buffer.hasRemaining()) {
                        client.write(buffer);
                    }
                    buffer.clear();
                } else if (num == 0) {
                    break;
                } else {
                    log.info("Client {} closed", client.getRemoteAddress());
                    selectedKey.cancel();
                    break;
                }
            }
        } catch (IOException e) {
            log.error("Read buffer error because of {}", e.getMessage(), e);
        }
    }

    private void acceptHandler(SelectionKey selectedKey) {
        log.info("Accept event handler");
        WorkerRunnable workerRunnable = wtg.nextWorker();
        try  {
            ServerSocketChannel server = (ServerSocketChannel) selectedKey.channel();
            SocketChannel client = server.accept();
            workerRunnable.addChancel(client);
            // select() 为阻塞方法, 调用 wakeup() 使 select() 立即返回
            workerRunnable.getSelector().wakeup();
        } catch (Exception e) {
            log.error("Accept error because of {}", e.getMessage(), e);
        }
    }
}
