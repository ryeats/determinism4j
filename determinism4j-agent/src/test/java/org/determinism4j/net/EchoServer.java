/*
 * Copyright 2026-2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.determinism4j.net;

import java.io.BufferedReader;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketImpl;
import java.net.SocketImplFactory;

public class EchoServer implements Closeable {

  private final Thread thread;
  private volatile boolean running;
  private ServerSocket serverSocket;

  public EchoServer(int port) throws IOException {
    serverSocket = new ServerSocket(port);
    //    serverSocket = new InVmServerSocket(port);
    //    System.out.println("Echo server listening on port " + port);
    running = true;
    thread = Thread.ofVirtual().start(this::start);
  }

  private void start() {
    while (running) {
      try {
        Socket clientSocket = serverSocket.accept();
        Thread.ofVirtual().start(() -> handleClient(clientSocket));
      } catch (Exception e) {

      }
    }
  }

  private void block() throws InterruptedException {
    thread.join();
  }

  private static void handleClient(Socket socket) {
    try (socket;
        BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream()));
        PrintWriter writer = new PrintWriter(socket.getOutputStream(), true)) {
      String line;
      while ((line = reader.readLine()) != null) {
        writer.println(line.toUpperCase());
      }
    } catch (IOException e) {
      System.out.println("Client disconnected or error: " + e.getMessage());
    }
  }

  @Override
  public void close() {
    running = false;
    if (serverSocket != null) {
      try {
        serverSocket.close();
      } catch (IOException e) {

      }
    }
  }

  public static void main(String... args) throws Exception {
    Socket.setSocketImplFactory(
        new SocketImplFactory() {
          @Override
          public SocketImpl createSocketImpl() {
            InVmSocketImpl socket = new InVmSocketImpl();
            socket.setProfile(new NetworkProfile(1000, 100, 0.0, 1460));
            return socket;
          }
        });
    ServerSocket.setSocketFactory(
        new SocketImplFactory() {
          @Override
          public SocketImpl createSocketImpl() {
            InVmSocketImpl socket = new InVmSocketImpl();
            socket.setProfile(new NetworkProfile(1000, 100, 0.0, 1460));
            return socket;
          }
        });
    EchoServer server = new EchoServer(4242);
    EchoClient client = new EchoClient("localhost", 4242);
    EchoClient client2 = new EchoClient("localhost", 4242);
    System.out.println(
        client.send(
            "test2DSfasdfasdddasf4e534tsjsxvncfghrfgh123456890-=44323wqeqweqwe22222234234waedrawefasdfa3e42342q3adfawe34a3242a432aedfadf_qwerty"));
    System.out.println(client2.send("tasdferqw3424"));
    System.out.println(client.send("qwerqwer"));
    server.close();
  }
}
