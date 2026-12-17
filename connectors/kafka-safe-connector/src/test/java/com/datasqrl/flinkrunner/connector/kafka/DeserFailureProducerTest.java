/*
 * Copyright © 2026 DataSQRL (contact@datasqrl.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.datasqrl.flinkrunner.connector.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Properties;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;

public class DeserFailureProducerTest {

  private static final String TOPIC = "test-topic";
  private Properties consumerProps;

  @BeforeEach
  void setUp() {
    consumerProps = new Properties();
    consumerProps.setProperty("bootstrap.servers", "localhost:9092");
  }

  @Test
  void send_shouldInitializeKafkaProducerAndSendRecord() throws Exception {
    try (MockedConstruction<KafkaProducer> mocked = mockConstruction(KafkaProducer.class)) {
      DeserFailureProducer producer = new DeserFailureProducer(TOPIC, consumerProps);

      byte[] key = "key".getBytes();
      byte[] value = "{\"name\":\"Tiếng Việt\"}\n".getBytes(StandardCharsets.UTF_8);
      ConsumerRecord<byte[], byte[]> record = new ConsumerRecord<>(TOPIC, 0, 0L, key, value);

      IOException error = new IOException("Invalid \"value\"\nnext line");
      producer.send(record, error);

      KafkaProducer<byte[], byte[]> kafkaProducer = mocked.constructed().get(0);
      ArgumentCaptor<ProducerRecord> captor = ArgumentCaptor.forClass(ProducerRecord.class);
      verify(kafkaProducer).send(captor.capture());
      ProducerRecord<byte[], byte[]> sent = captor.getValue();
      var payload = new ObjectMapper().readTree(sent.value());
      assertThat(sent.topic()).isEqualTo(TOPIC);
      assertThat(sent.key()).isEqualTo(key);
      assertThat(payload.size()).isEqualTo(3);
      assertThat(payload.get("value").asText())
          .isEqualTo(new String(value, StandardCharsets.UTF_8));
      assertThat(payload.get("error_message").asText()).isEqualTo(error.getMessage());
    }
  }

  @Test
  void send_shouldLogWhenRecordIsNullAndNotSendAnything() throws Exception {
    try (MockedConstruction<KafkaProducer> mocked = mockConstruction(KafkaProducer.class)) {
      DeserFailureProducer producer = new DeserFailureProducer(TOPIC, consumerProps);
      producer.send(null, new IOException("Failure"));

      KafkaProducer<byte[], byte[]> kafkaProducer = mocked.constructed().get(0);
      verify(kafkaProducer, never()).send(any());
    }
  }
}
