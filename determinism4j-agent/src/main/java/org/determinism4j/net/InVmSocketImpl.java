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

import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.io.OutputStream;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.net.SocketException;
import java.net.SocketImpl;
import java.net.SocketOptions;
import java.net.SocketTimeoutException;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.determinism4j.bootstrap.SimulationTime;

public class InVmSocketImpl extends SocketImpl {
  private static final AtomicInteger CLIENT_PORT_COUNTER = new AtomicInteger(49152);
  protected BlockingQueue<DataPacket> inboundQueue;
  protected BlockingQueue<DataPacket> outboundQueue;
  private final BlockingQueue<InVmSocketImpl> connectionQueue = new LinkedBlockingQueue<>();
  private static final ExecutorService executorService =
      Executors.newVirtualThreadPerTaskExecutor();

  private NetworkProfile profile = InVmNetworkRegistry.defaultNetworkProfile();

  // Stream implementations mapping Queue operations to standard I/O
  private InputStream inputStream;
  private OutputStream outputStream;

  // Connection Lifecycle Flags
  private volatile boolean isClosed = false;
  private volatile boolean isRemoteClosed = false;
  private volatile int soTimeout = 0; // 0 means infinite timeout

  private boolean canAccept = true;

  public boolean canAccept() {
    return isServer && canAccept;
  }

  public void setCanAccept(boolean canAccept) {
    this.canAccept = canAccept;
  }

  private boolean isServer = false;
  private boolean isBound = false;

  public InVmSocketImpl() {}

  public InVmSocketImpl(NetworkProfile profile) {
    this.profile = profile;
  }

  @Override
  protected void create(boolean stream) throws IOException {
    // Initialization handled during connect/bind
  }

  @Override
  protected void listen(int backlog) throws IOException {
    // Handled by the ServerSocket binding process
    this.isServer = true;
  }

  @Override
  protected void bind(InetAddress host, int localport) throws IOException {
    this.address = host;
    this.localport = localport;
    this.isBound = true;
    InVmNetworkRegistry.bind(localport, this);
  }

  @Override
  protected void connect(String host, int port) throws IOException {
    connect(InetAddress.getByName(host), port);
  }

  @Override
  protected void connect(InetAddress address, int port) throws IOException {
    isServer = false;
    InVmSocketImpl serverImpl;
    try {
      serverImpl = InVmNetworkRegistry.fetchServer(port);
    } catch (InterruptedException e) {
      throw new InterruptedIOException("Connect interrupted");
    }
    if (serverImpl == null) {
      throw new ConnectException("Connection refused to port " + port);
    }

    // Create buffers for bidirectional pipe
    this.inboundQueue = new LinkedBlockingQueue<>();
    this.outboundQueue = new LinkedBlockingQueue<>();
    this.address = address;
    this.port = port;
    if (this.localport == 0) {
      this.localport = CLIENT_PORT_COUNTER.getAndIncrement();
      InVmNetworkRegistry.bind(this.localport, this);
      this.isBound = true;
    }

    InVmSocketImpl serverAcceptedPeer = new InVmSocketImpl(this.profile);
    serverAcceptedPeer.inboundQueue = this.outboundQueue; // Server reads what client writes
    serverAcceptedPeer.outboundQueue = this.inboundQueue; // Server writes what client reads
    serverAcceptedPeer.port = this.localport;
    serverAcceptedPeer.address = address;
    serverAcceptedPeer.localport = port;

    // Handshake: Hand the peer socket over to the server's accept queue
    serverImpl.connectionQueue.add(serverAcceptedPeer);
  }

  @Override
  protected void accept(SocketImpl s) throws IOException {
    try {
      // Block until a client attempts to connect to our central registry
      InVmSocketImpl clientPeer = this.connectionQueue.take();

      // Transfer the memory queues directly to the accepted client socket impl
      InVmSocketImpl target = (InVmSocketImpl) s;
      target.port = clientPeer.port;
      target.localport = this.port;
      target.address = this.address;
      target.inboundQueue = clientPeer.inboundQueue;
      target.outboundQueue = clientPeer.outboundQueue;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new InterruptedIOException("Accept interrupted");
    }
  }

  public NetworkProfile profile() {
    return profile;
  }

  public void setProfile(NetworkProfile profile) {
    this.profile = profile;
  }

  // Handle standard SO_TIMEOUT options configuration
  @Override
  public void setOption(int optID, Object value) throws SocketException {
    if (optID == SocketOptions.SO_TIMEOUT) {
      this.soTimeout = (Integer) value;
    }
  }

  @Override
  public Object getOption(int optID) throws SocketException {
    if (optID == SocketOptions.SO_TIMEOUT) {
      return this.soTimeout;
    }
    return null;
  }

  @Override
  protected OutputStream getOutputStream() throws IOException {
    if (outputStream == null) {
      outputStream = new SocketOutputStream();
    }
    return outputStream;
  }

  @Override
  protected InputStream getInputStream() throws IOException {
    if (inputStream == null) {
      inputStream = new SocketInputStream();
    }
    return inputStream;
  }

  @Override
  public void close() throws IOException {
    if (isClosed) {
      return;
    }
    isClosed = true;

    if (isBound) {
      InVmNetworkRegistry.unbind(this.localport);
      isBound = false;
    }
    if (outboundQueue != null) {
      outboundQueue.add(DataPacket.createEof());
    }
  }

  @Override
  protected int available() throws IOException {
    return inboundQueue.size();
  }

  @Override
  protected void connect(SocketAddress addr, int timeout) throws IOException {
    InetAddress inetAddr = ((InetSocketAddress) addr).getAddress();
    int port = ((InetSocketAddress) addr).getPort();
    Future<Boolean> future =
        executorService.submit(
            () -> {
              connect(inetAddr, port);
              return true;
            });

    try {
      if (timeout == 0) {
        future.get();
      } else {
        future.get(timeout, TimeUnit.MILLISECONDS);
      }
    } catch (TimeoutException e) {
      close();
      throw new SocketTimeoutException("Connection to " + inetAddr + ":" + port + " timed out");
    } catch (ExecutionException e) {
      close();
      throw new RuntimeException(e);
    } catch (InterruptedException e) {
      close();
      throw new InterruptedIOException("Closed by interrupt");
    }
  }

  @Override
  protected void sendUrgentData(int data) throws IOException {}

  private class SocketOutputStream extends OutputStream {
    @Override
    public void write(int b) throws IOException {
      write(new byte[] {(byte) b}, 0, 1);
    }

    @Override
    public void write(byte[] b, int off, int len) throws IOException {
      if (isClosed) {
        throw new SocketException("Socket is closed");
      }
      if (isRemoteClosed) {
        throw new SocketException("Broken pipe: Remote peer closed connection");
      }
      if (b == null) {
        throw new NullPointerException();
      }
      if (off < 0 || len < 0 || len > b.length - off) {
        throw new IndexOutOfBoundsException();
      }
      if (len == 0) {
        return;
      }

      int bytesSent = 0;
      // Fragment your original broad payload into the max segment size segments
      while (bytesSent < len) {
        int chunkLen = Math.min(profile.maxSegmentSize(), len - bytesSent);
        byte[] segmentPayload = new byte[chunkLen];
        System.arraycopy(b, off + bytesSent, segmentPayload, 0, chunkLen);

        // Every individual segment chunk calculates its own unique network delay
        long deliveryTime = SimulationTime.onCurrentTimeMillis() + profile.calculateDelay();

        try {
          outboundQueue.put(DataPacket.createData(segmentPayload, deliveryTime));
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new InterruptedIOException("Write interrupted");
        }
        bytesSent += chunkLen;
      }
    }
  }

  private class SocketInputStream extends InputStream {
    // Buffer to store leftover bytes when a data packet is larger than the requested read
    // size
    private byte[] residualBuffer = new byte[0];
    private int residualOffset = 0;

    @Override
    public int read() throws IOException {
      byte[] oneByte = new byte[1];
      int count = read(oneByte, 0, 1);
      return (count == -1) ? -1 : (oneByte[0] & 0xFF);
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
      if (isClosed) {
        throw new SocketException("Socket is closed");
      }
      if (b == null) {
        throw new NullPointerException();
      }
      if (off < 0 || len < 0 || len > b.length - off) {
        throw new IndexOutOfBoundsException();
      }
      if (len == 0) {
        return 0;
      }

      // 1. Drain residual data left over from the last packet fetch
      int residualAvailable = residualBuffer.length - residualOffset;
      if (residualAvailable > 0) {
        int bytesToCopy = Math.min(len, residualAvailable);
        System.arraycopy(residualBuffer, residualOffset, b, off, bytesToCopy);
        residualOffset += bytesToCopy;
        return bytesToCopy;
      }

      // If remote side sent EOF earlier, return immediately
      if (isRemoteClosed) {
        return -1;
      }

      try {
        // 2. Pull only the *next immediate segment chunk* from the network pipe
        DataPacket packet;
        if (soTimeout > 0) {
          packet = inboundQueue.poll(soTimeout, TimeUnit.MILLISECONDS);
          if (packet == null) {
            throw new SocketTimeoutException("Read timed out after " + soTimeout + " ms");
          }
        } else {
          packet = inboundQueue.take();
        }

        // 3. Catch structural shutdown sentinels (TCP FIN equivalents)
        if (packet.isEof()) {
          isRemoteClosed = true;
          return -1;
        }

        // 4. Block the virtual thread until *this particular chunk's* delay expires
        long now = SimulationTime.onCurrentTimeMillis();
        if (packet.targetDeliveryTime() > now) {
          Thread.sleep(packet.targetDeliveryTime() - now);
        }

        byte[] payload = packet.payload();

        // 5. Deliver only this partial segment chunk to the application layer.
        // If the application asked for more data than this single chunk contains,
        // it returns immediately with a partial read count. The app must call read() again
        // to pull the next delayed chunk.
        if (payload.length <= len) {
          System.arraycopy(payload, 0, b, off, payload.length);
          return payload.length;
        }

        // 5. If the individual chunk itself exceeds the read target, partition it
        System.arraycopy(payload, 0, b, off, len);
        residualBuffer = payload;
        residualOffset = len;
        return len;

      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return -1;
      }
    }
  }
}
