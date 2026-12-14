/*
 * Copyright 2026 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.google.cloud.storage;

import static com.google.common.truth.Truth.assertThat;

import com.google.api.gax.grpc.InstantiatingGrpcChannelProvider;
import com.google.cloud.NoCredentials;
import com.google.storage.v2.StorageSettings;
import org.junit.Test;

/** Unit tests for {@code -Dgcs.java.grpc.channels} static channel-pool wiring. */
public class GrpcStorageOptionsChannelPoolTest {

  private static final String PROP = "gcs.java.grpc.channels";

  @Test
  public void defaultUsesSingleChannelWhenPropertyUnset() throws Exception {
    String prev = System.getProperty(PROP);
    System.clearProperty(PROP);
    try {
      assertThat(GrpcStorageOptions.configuredGrpcChannelCount()).isEqualTo(0);
      StorageSettings settings =
          StorageOptions.grpc()
              .setProjectId("test-project")
              .setCredentials(NoCredentials.getInstance())
              .setAttemptDirectPath(false)
              .setEnableGrpcClientMetrics(false)
              .build()
              .getStorageSettings();
      InstantiatingGrpcChannelProvider provider =
          (InstantiatingGrpcChannelProvider) settings.getTransportChannelProvider();
      assertThat(provider.getChannelPoolSettings().getInitialChannelCount()).isEqualTo(1);
      assertThat(provider.getChannelPoolSettings().getMinChannelCount()).isEqualTo(1);
      assertThat(provider.getChannelPoolSettings().getMaxChannelCount()).isEqualTo(1);
    } finally {
      restoreProp(prev);
    }
  }

  @Test
  public void configuredGrpcChannelsAppliesStaticChannelPoolSettings() throws Exception {
    String prev = System.getProperty(PROP);
    System.setProperty(PROP, "192");
    try {
      assertThat(GrpcStorageOptions.configuredGrpcChannelCount()).isEqualTo(192);
      StorageSettings settings =
          StorageOptions.grpc()
              .setProjectId("test-project")
              .setCredentials(NoCredentials.getInstance())
              .setAttemptDirectPath(false)
              .setEnableGrpcClientMetrics(false)
              .build()
              .getStorageSettings();
      InstantiatingGrpcChannelProvider provider =
          (InstantiatingGrpcChannelProvider) settings.getTransportChannelProvider();
      assertThat(provider.getChannelPoolSettings().getInitialChannelCount()).isEqualTo(192);
      assertThat(provider.getChannelPoolSettings().getMinChannelCount()).isEqualTo(192);
      assertThat(provider.getChannelPoolSettings().getMaxChannelCount()).isEqualTo(192);
    } finally {
      restoreProp(prev);
    }
  }

  private static void restoreProp(String prev) {
    if (prev == null) {
      System.clearProperty(PROP);
    } else {
      System.setProperty(PROP, prev);
    }
  }
}
