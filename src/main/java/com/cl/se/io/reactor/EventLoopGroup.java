package com.cl.se.io.reactor;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.channels.ServerSocketChannel;
import java.util.ArrayList;
import java.util.List;

/**
 * @author lanchen
 * @version [版本号, 2025/10/3]
 * @see [相关类/方法]
 * @since [产品/模块版本]
 */
@Slf4j
public class EventLoopGroup {

    List<WorkerRunnable> workerRunnableList = new ArrayList<>();

    public EventLoopGroup(int num) {
        for (int i = 0; i < num; i++) {
            WorkerRunnable workerRunnable = new WorkerRunnable(this);
            workerRunnableList.add(workerRunnable);
            new Thread(workerRunnable).start();
        }
    }

    public WorkerRunnable nextWorker(){
        return workerRunnableList.get((int)(Math.random() * workerRunnableList.size()));
    }

    public void bind(int port){
        WorkerRunnable workerRunnable = nextWorker();
        ServerSocketChannel serverSocketChannel;
        try {
            serverSocketChannel = ServerSocketChannel.open();
            serverSocketChannel.configureBlocking(false);
            serverSocketChannel.bind(new InetSocketAddress(port));
            workerRunnable.addChancel(serverSocketChannel);
            workerRunnable.getSelector().wakeup();
        } catch (IOException e){
            log.error("Bind error because of {}", e.getMessage(), e);
        }
    }


}
