/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import java.time.Duration;
import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/** Checks identity assignment and cached lookups with the Kafka producer's public API. */
public final class ClientInstanceIdProbe {
    private ClientInstanceIdProbe() {}

    public static void main(String[] args) {
        if (args.length != 1) {
            throw new IllegalArgumentException("usage: ClientInstanceIdProbe <bootstrap>");
        }
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, args[0]);
        props.put(ProducerConfig.ENABLE_METRICS_PUSH_CONFIG, true);
        Uuid first = checkProducer(props);
        Uuid second = checkProducer(props);
        if (first.equals(second)) {
            throw new AssertionError("Two producers received the same client instance id " + first);
        }
    }

    private static Uuid checkProducer(Properties props) {
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(
                props, new ByteArraySerializer(), new ByteArraySerializer())) {
            Duration timeout = Duration.ofSeconds(5);
            long start = System.nanoTime();
            Uuid id = producer.clientInstanceId(timeout);
            Duration elapsed = Duration.ofNanos(System.nanoTime() - start);
            if (id == null || Uuid.ZERO_UUID.equals(id)) {
                throw new AssertionError("Expected a nonzero client instance id, got " + id + " after " + elapsed);
            }
            if (elapsed.compareTo(timeout) >= 0) {
                throw new AssertionError("clientInstanceId took " + elapsed + " with timeout " + timeout);
            }
            if (!id.equals(producer.clientInstanceId(Duration.ZERO))) {
                throw new AssertionError("The producer did not retain its client instance id");
            }
            System.out.println("clientInstanceId=" + id + " elapsedMs=" + elapsed.toMillis());
            return id;
        }
    }
}
