/*
 * Copyright Terracotta, Inc.
 * Copyright IBM Corp. 2024, 2025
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

package org.ehcache.xml;

import org.junit.BeforeClass;
import org.junit.Test;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URL;
import java.net.URLConnection;
import java.net.URLStreamHandler;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;

/**
 * Verifies that a classpath URL whose host is populated (for example
 * {@code classpath://configs/one-cache.xml}) is still resolved as a classpath resource.
 */
public class ClasspathUrlXmlConfigurationTest {

  @BeforeClass
  public static void registerClasspathHandler() {
    URL.setURLStreamHandlerFactory(protocol -> "classpath".equals(protocol) ? new TestClasspathHandler() : null);
  }

  @Test
  public void readsConfigurationFromClasspathUrlWithAuthority() throws Exception {
    URL resource = new URL("classpath://configs/one-cache.xml");

    XmlConfiguration configuration = new XmlConfiguration(resource);

    assertThat(configuration.getURL(), equalTo(resource));
    assertThat(configuration.getCacheConfigurations().containsKey("bar"), equalTo(true));
  }

  private static class TestClasspathHandler extends URLStreamHandler {
    @Override
    protected URLConnection openConnection(URL url) throws IOException {
      String path = url.getPath();
      if (path.startsWith("/")) {
        path = path.substring(1);
      }
      URL resource = Thread.currentThread().getContextClassLoader().getResource(path);
      if (resource == null) {
        throw new FileNotFoundException(url.toString());
      }
      return resource.openConnection();
    }
  }
}
