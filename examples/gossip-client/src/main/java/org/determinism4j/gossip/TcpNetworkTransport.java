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
package org.determinism4j.gossip;

import java.io.EOFException;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.BiConsumer;

public class TcpNetworkTransport implements NetworkTransport {

  private final NetworkAddress localAddress;
  private final ServerSocket serverSocket;
  private final ConcurrentHashMap<NetworkAddress, TcpSession> sessions = new ConcurrentHashMap<>();
  private final ExecutorService ioExecutor;
  private BiConsumer<NetworkAddress, Serializable> dispatcher;
  private volatile boolean running = true;

  public TcpNetworkTransport(NetworkAddress localAddress) throws IOException {
    this.localAddress = localAddress;
    this.serverSocket = new ServerSocket(localAddress.port());
    this.ioExecutor = Executors.newVirtualThreadPerTaskExecutor();
  }

  @Override
  public void start(BiConsumer<NetworkAddress, Serializable> messageDispatcher) throws IOException {
    this.dispatcher = messageDispatcher;

    ioExecutor.submit(
        () -> {
          while (running) {
            try {
              Socket socket = serverSocket.accept();
              ioExecutor.submit(() -> handleIncomingSocket(socket));
            } catch (IOException e) {
              if (!running) break;
            }
          }
        });
  }

  @Override
  public void sendMessage(NetworkAddress target, Serializable message) throws IOException {
    if (!running) throw new IOException("Transport has been closed");

    // Transparent lifecycle hook: Reuse the connection, or establish a permanent one if absent
    TcpSession session = sessions.get(target);
    if (session == null) {
      session = initiateSession(target);
    }

    if (session != null) {
      session.send(message);
    } else {
      throw new IOException("Failed to establish a permanent connection to " + target);
    }
  }

  private synchronized TcpSession initiateSession(NetworkAddress target) {
    // Double-check map inside synchronized boundary
    return sessions.computeIfAbsent(
        target,
        addr -> {
          try {
            Socket socket = new Socket(addr.host(), addr.port());
            ObjectOutputStream oos = new ObjectOutputStream(socket.getOutputStream());
            ObjectInputStream ois = new ObjectInputStream(socket.getInputStream());

            // Identity Handshake
            oos.writeObject(localAddress);
            oos.flush();

            TcpSession session = new TcpSession(addr, socket, oos, ois);
            ioExecutor.submit(session::readLoop);
            return session;
          } catch (IOException e) {
            return null; // Let failure detectors handle dead nodes transparently
          }
        });
  }

  private void handleIncomingSocket(Socket socket) {
    try {
      ObjectInputStream ois = new ObjectInputStream(socket.getInputStream());
      ObjectOutputStream oos = new ObjectOutputStream(socket.getOutputStream());

      // Identity Handshake
      NetworkAddress remoteAddress = (NetworkAddress) ois.readObject();

      TcpSession session = new TcpSession(remoteAddress, socket, oos, ois);

      // Deduplication: If an outbound session exists, gracefully reject this inbound duplicate
      if (sessions.putIfAbsent(remoteAddress, session) == null) {
        session.readLoop();
      } else {
        session.closeQuietly();
      }
    } catch (Exception e) {
      try {
        socket.close();
      } catch (IOException ignored) {
      }
    }
  }

  @Override
  public void close() throws Exception {
    running = false;
    sessions.values().forEach(TcpSession::closeQuietly);
    sessions.clear();
    if (!serverSocket.isClosed()) serverSocket.close();
    ioExecutor.shutdownNow();
  }

  /** Managed long-lived channel worker thread instance. */
  private class TcpSession {
    private final NetworkAddress remoteAddress;
    private final Socket socket;
    private final ObjectOutputStream oos;
    private final ObjectInputStream ois;
    private final Object writeLock = new Object();

    public TcpSession(
        NetworkAddress remoteAddress,
        Socket socket,
        ObjectOutputStream oos,
        ObjectInputStream ois) {
      this.remoteAddress = remoteAddress;
      this.socket = socket;
      this.oos = oos;
      this.ois = ois;
    }

    public void send(Serializable msg) throws IOException {
      synchronized (writeLock) {
        oos.writeObject(msg);
        oos.flush();
        oos.reset(); // Keep memory usage bounded over long-lived reuse patterns
      }
    }

    public void readLoop() {
      try {
        while (running && !socket.isClosed()) {
          // Continuous streaming over the same open pipeline channel
          Serializable message = (Serializable) ois.readObject();
          dispatcher.accept(remoteAddress, message);
        }
      } catch (EOFException | SocketException e) {
        // Handled gracefully when the remote peer shuts down or severs the socket link
        handleFailure();
      } catch (Exception e) {
        handleFailure();
      }
    }

    private void handleFailure() {
      sessions.remove(remoteAddress, this);
      closeQuietly();
    }

    public void closeQuietly() {
      try {
        socket.close();
      } catch (IOException ignored) {
      }
    }
  }
}
