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

import java.util.Arrays;

/** Encapsulates an optimized array chunk or control signal traveling over the network. */
public record DataPacket(byte[] payload, long targetDeliveryTime, boolean isEof) {
  public DataPacket {
    if (payload != null) {
      payload = Arrays.copyOf(payload, payload.length);
    }
  }

  public static DataPacket createData(byte[] data, long deliveryTime) {
    return new DataPacket(data, deliveryTime, false);
  }

  public static DataPacket createEof() {
    return new DataPacket(null, 0, true);
  }

  @Override
  public byte[] payload() {
    return payload != null ? Arrays.copyOf(payload, payload.length) : null;
  }
}
