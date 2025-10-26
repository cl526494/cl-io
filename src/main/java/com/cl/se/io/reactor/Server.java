package com.cl.se.io.reactor;

/**
 * @author lanchen
 * @version [版本号, 2025/10/3]
 * @see [相关类/方法]
 * @since [产品/模块版本]
 */
public class Server {

    private static final int DEFAULT_PORT = 9090;

    public static void main(String[] args) {
        EventLoopGroup eventLoopGroup = new EventLoopGroup(3);
        eventLoopGroup.bind(DEFAULT_PORT);
    }

}
