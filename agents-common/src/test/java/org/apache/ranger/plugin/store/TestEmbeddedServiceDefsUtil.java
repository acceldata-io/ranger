/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.ranger.plugin.store;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.InputStream;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;

import org.apache.ranger.plugin.model.RangerServiceDef;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TestEmbeddedServiceDefsUtil {
	private static final String XSTORE = EmbeddedServiceDefsUtil.EMBEDDED_SERVICEDEF_XSTORE_NAME;

	/** Stands in for a plugin class; packaged by the test in a jar under ranger-plugins. */
	public static class SamplePlugin {
	}

	@TempDir
	Path webappClasses;

	@Test
	void xstoreServiceDefIsNotCreatedWithoutPlugin() throws Exception {
		ServiceStore store = mock(ServiceStore.class);
		when(store.createServiceDef(any())).thenAnswer(invocation -> invocation.getArgument(0));

		EmbeddedServiceDefsUtil.instance().init(store);

		verify(store, never()).createServiceDef(argThat(def -> def != null && XSTORE.equals(def.getName())));
		verify(store).createServiceDef(argThat(def -> def != null && "hdfs".equals(def.getName())));
	}

	@Test
	void existingXstoreServiceDefIsStillResolvedWithoutPlugin() throws Exception {
		RangerServiceDef existing = new RangerServiceDef();
		existing.setId(301L);
		existing.setName(XSTORE);

		ServiceStore store = mock(ServiceStore.class);
		when(store.getServiceDefByName(XSTORE)).thenReturn(existing);

		EmbeddedServiceDefsUtil.instance().init(store);

		assertEquals(301L, EmbeddedServiceDefsUtil.instance().getXstoreServiceDefId());
	}

	@Test
	void xstoreImplClassMatchesServiceDef() throws Exception {
		assertEquals(EmbeddedServiceDefsUtil.XSTORE_IMPL_CLASS_NAME,
				EmbeddedServiceDefsUtil.instance().getEmbeddedServiceDef(XSTORE).getImplClass());
	}

	@Test
	void pluginClassIsFoundInPluginDirectory() throws Exception {
		String className = SamplePlugin.class.getName();
		String classFile = className.replace('.', '/') + ".class";
		Path pluginDir = Files.createDirectories(webappClasses.resolve("ranger-plugins").resolve(XSTORE));

		try (JarOutputStream jar = new JarOutputStream(Files.newOutputStream(pluginDir.resolve("plugin.jar")));
				InputStream in = getClass().getClassLoader().getResourceAsStream(classFile)) {
			jar.putNextEntry(new JarEntry(classFile));
			byte[] buffer = new byte[4096];
			for (int len = in.read(buffer); len != -1; len = in.read(buffer)) {
				jar.write(buffer, 0, len);
			}
			jar.closeEntry();
		}

		// parent=null keeps the test classpath out, as Ranger Admin's classpath does not have plugin classes
		try (URLClassLoader webapp = new URLClassLoader(new URL[] {webappClasses.toUri().toURL()}, null)) {
			assertThrows(ClassNotFoundException.class, () -> Class.forName(className, false, webapp));
			assertTrue(EmbeddedServiceDefsUtil.isPluginClassAvailable(XSTORE, className, webapp));
			assertFalse(EmbeddedServiceDefsUtil.isPluginClassAvailable("other", className, webapp));
		}
	}
}
