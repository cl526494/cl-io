package com.cl.se.io.bio;


import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.ServerSocket;
import java.net.Socket;

/**
 * Socket BIO 服务端
 *
 * @author lanchen
 * @version [版本号, 2025/10/1]
 * @see [相关类/方法]
 * @since [产品/模块版本]
 */
public class SocketBIO {

    /**
     * <一句话功能描述>
     * <功能详细描述>
     *
     * @author lanchen
     * @since 2025/10/1 10:56
     */
    public static void main(String[] args) throws Exception {
        // 监听 9090 端口
        // 内核会新建一个 fd 用于监听 9090 端口
        try (ServerSocket server = new ServerSocket(9090, 20)) {
            System.out.println("Init server,Start socket listen to port 9090");
            // 阻塞,验证应用程序未及时读取内核数据场景
            // System.in.read();
            // 循环监听
            while (true) {
                // 系统调用 accept(),阻塞
                Socket client = server.accept();
                System.out.println("New client connected from port " + client.getPort());

                new Thread(() -> {
                    InputStream in = null;
                    try {
                        in = client.getInputStream();
                        BufferedReader reader = new BufferedReader(new InputStreamReader(in));
                        while (true) {
                            // 系统调用 read(),阻塞
                            String dataLine = reader.readLine();
                            if (null != dataLine) {
                                System.out.println(dataLine);
                            } else {
                                client.close();
                                break;
                            }
                        }
                        System.out.println("Client close from port " + client.getPort());
                    } catch (IOException e) {
                        System.out.println("Read buffer failure because of " + e.getMessage());
                    }
                }).start();

            }
        }
    }
}
