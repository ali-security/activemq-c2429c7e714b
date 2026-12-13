/**
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.activemq.util;

import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.nio.file.Paths;

/**
 * Validation of the keys used to look up service implementations in a
 * {@link FactoryFinder} (or {@link LogWriterFinder}) directory.
 *
 * The finders append the key to their configured directory, load the
 * properties file found there and instantiate the class it names. A key
 * containing path separators or relative ".." sections could therefore load
 * and instantiate a class named by any properties file on the classpath, so
 * keys are validated before they are used.
 *
 * @see <a href="https://www.cve.org/CVERecord?id=CVE-2026-33227">CVE-2026-33227</a>
 */
public final class FactoryFinderSupport {

    private FactoryFinderSupport() {
    }

    /**
     * Validates that the given key only selects a service file inside the
     * given directory.
     *
     * @param path the directory the finder searches for implementations
     * @param key the key that is appended to the directory
     * @throws InstantiationException if the key contains path separators or
     *         escapes the configured directory
     */
    public static void validateKey(final String path, final String key) throws InstantiationException {
        // Validate the key has no path separators
        if (containsPathSeparators(key)) {
            throw new InstantiationException("Provided key may not contain path separators");
        }

        // Normalize the base path with the given key. This
        // will resolve/remove any relative ".." sections of the path.
        // Example: "/dir1/dir2/dir3/../file" becomes "/dir1/dir2/file"
        final Path resolvedPath;
        try {
            resolvedPath = Paths.get(path).resolve(key).normalize();
        } catch (InvalidPathException e) {
            throw new InstantiationException("Provided key is not a valid path: " + e.getMessage());
        }

        // Validate the resolved path is still within the original defined
        // root path and throw an error of it is not.
        if (!resolvedPath.startsWith(path)) {
            throw new InstantiationException("Provided key escapes the FactoryFinder configured directory");
        }
    }

    public static boolean containsPathSeparators(String str) {
        // Check for forward and backslash
        return str.contains("/") || str.contains("\\");
    }
}
