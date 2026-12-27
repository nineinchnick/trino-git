/*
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
package pl.net.was.trino.git;

import com.google.common.base.Splitter;
import io.trino.spi.TrinoException;
import org.apache.sshd.client.config.hosts.KnownHostEntry;
import org.apache.sshd.common.NamedResource;
import org.apache.sshd.common.config.keys.FilePasswordProvider;
import org.apache.sshd.common.config.keys.KeyUtils;
import org.apache.sshd.common.util.security.SecurityUtils;
import org.eclipse.jgit.transport.CredentialsProvider;
import org.eclipse.jgit.transport.sshd.JGitKeyCache;
import org.eclipse.jgit.transport.sshd.ServerKeyDatabase;
import org.eclipse.jgit.transport.sshd.SshdSessionFactory;
import org.eclipse.jgit.transport.sshd.SshdSessionFactoryBuilder;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyPair;
import java.security.PublicKey;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static pl.net.was.trino.git.GitErrorCode.GIT_AUTHENTICATION_ERROR;
import static pl.net.was.trino.git.GitErrorCode.GIT_OPEN_ERROR;

final class GitSshSessionFactory
{
    private GitSshSessionFactory() {}

    static SshdSessionFactory create(Path isolatedHomeDir, RepositoryCredentials credentials)
    {
        requireNonNull(isolatedHomeDir, "isolatedHomeDir is null");
        requireNonNull(credentials, "credentials is null");

        Path sshDir = isolatedHomeDir.resolve("ssh");
        SshdSessionFactoryBuilder builder = new SshdSessionFactoryBuilder()
                .setHomeDirectory(isolatedHomeDir.toFile())
                .setSshDirectory(sshDir.toFile())
                .setConfigFile(_ -> null)
                .setConnectorFactory(null)
                .setPreferredAuthentications("publickey")
                .setDefaultIdentities(_ -> List.of())
                .setDefaultKnownHostsFiles(_ -> credentials.sshKnownHostsPath().map(List::of).orElse(List.of()))
                .setServerKeyDatabase((_, _) -> new StrictKnownHostsDatabase(
                        credentials.sshKnownHostsPath(),
                        credentials.sshStrictHostKeyChecking()));

        if (credentials.sshPrivateKey().isPresent() || credentials.sshPrivateKeyPath().isPresent()) {
            builder.setDefaultKeysProvider(_ -> loadKeyPairs(credentials));
        }

        return builder.build(new JGitKeyCache());
    }

    private static List<KeyPair> loadKeyPairs(RepositoryCredentials credentials)
    {
        byte[] keyBytes;
        String resourceName;
        if (credentials.sshPrivateKey().isPresent()) {
            keyBytes = credentials.sshPrivateKey().orElseThrow().getBytes(UTF_8);
            resourceName = "inline-ssh-key";
        }
        else {
            Path keyPath = credentials.sshPrivateKeyPath().orElseThrow();
            resourceName = keyPath.getFileName().toString();
            try {
                keyBytes = Files.readAllBytes(keyPath);
            }
            catch (IOException e) {
                throw new TrinoException(GIT_OPEN_ERROR, "Failed to read SSH private key (" + e.getClass().getSimpleName() + ")", e);
            }
        }
        FilePasswordProvider passwordProvider = credentials.sshPassphrase()
                .map(FilePasswordProvider::of)
                .orElse(FilePasswordProvider.EMPTY);
        try (InputStream input = new ByteArrayInputStream(keyBytes)) {
            Iterable<KeyPair> loaded = SecurityUtils.loadKeyPairIdentities(null, NamedResource.ofName(resourceName), input, passwordProvider);
            List<KeyPair> result = new ArrayList<>();
            if (loaded != null) {
                loaded.forEach(result::add);
            }
            if (result.isEmpty()) {
                throw new TrinoException(GIT_AUTHENTICATION_ERROR, "SSH authentication failed: no private keys found");
            }
            return List.copyOf(result);
        }
        catch (TrinoException e) {
            throw e;
        }
        catch (GeneralSecurityException | IOException e) {
            throw new TrinoException(GIT_AUTHENTICATION_ERROR, "SSH authentication failed: unable to decrypt or parse private key", e);
        }
    }

    static final class StrictKnownHostsDatabase
            implements ServerKeyDatabase
    {
        private final Optional<Path> knownHostsPath;
        private final boolean strictHostKeyChecking;

        StrictKnownHostsDatabase(Optional<Path> knownHostsPath, boolean strictHostKeyChecking)
        {
            this.knownHostsPath = knownHostsPath;
            this.strictHostKeyChecking = strictHostKeyChecking;
        }

        @Override
        public List<PublicKey> lookup(String connectAddress, InetSocketAddress remoteAddress, Configuration config)
        {
            if (knownHostsPath.isEmpty()) {
                return List.of();
            }
            List<KnownHostEntry> entries = readEntries();
            Optional<HostAndPort> requested = resolveRequestedHost(connectAddress, remoteAddress);
            Optional<HostAndPort> resolvedIp = resolveIpAddress(remoteAddress, requested);

            List<PublicKey> hostKeys = requested
                    .map(target -> collectOrdinaryKeys(entries, target))
                    .orElse(List.of());
            if (!hostKeys.isEmpty()) {
                return hostKeys;
            }
            return resolvedIp
                    .map(target -> collectOrdinaryKeys(entries, target))
                    .orElse(List.of());
        }

        @Override
        public boolean accept(
                String connectAddress,
                InetSocketAddress remoteAddress,
                PublicKey serverKey,
                Configuration config,
                CredentialsProvider provider)
        {
            if (knownHostsPath.isEmpty()) {
                return !strictHostKeyChecking;
            }
            List<KnownHostEntry> entries = readEntries();
            Optional<HostAndPort> requested = resolveRequestedHost(connectAddress, remoteAddress);
            Optional<HostAndPort> resolvedIp = resolveIpAddress(remoteAddress, requested);

            // explicit @revoked entries for either the requested host or resolved IP always reject
            if (requested.isPresent() && isRevoked(entries, requested.orElseThrow(), serverKey)) {
                return false;
            }
            if (resolvedIp.isPresent() && isRevoked(entries, resolvedIp.orElseThrow(), serverKey)) {
                return false;
            }

            // check the requested hostname strictly first so a matching IP entry cannot override a conflicting hostname entry
            if (requested.isPresent()) {
                MatchOutcome hostOutcome = matchOrdinaryEntries(entries, requested.orElseThrow(), serverKey);
                if (hostOutcome == MatchOutcome.MISMATCH) {
                    return false;
                }
                if (hostOutcome == MatchOutcome.MATCH) {
                    // also ensure resolved IP doesn't contradict the server key if present in known_hosts
                    if (resolvedIp.isPresent() && matchOrdinaryEntries(entries, resolvedIp.orElseThrow(), serverKey) == MatchOutcome.MISMATCH) {
                        return false;
                    }
                    return true;
                }
            }

            if (resolvedIp.isPresent()) {
                MatchOutcome ipOutcome = matchOrdinaryEntries(entries, resolvedIp.orElseThrow(), serverKey);
                if (ipOutcome == MatchOutcome.MISMATCH) {
                    return false;
                }
                if (ipOutcome == MatchOutcome.MATCH) {
                    return true;
                }
            }

            return !strictHostKeyChecking;
        }

        private List<KnownHostEntry> readEntries()
        {
            Path path = knownHostsPath.orElseThrow();
            if (!Files.isRegularFile(path)) {
                return List.of();
            }
            try {
                return KnownHostEntry.readKnownHostEntries(path);
            }
            catch (IOException e) {
                throw new TrinoException(GIT_OPEN_ERROR, "Failed to read SSH known_hosts file (" + e.getClass().getSimpleName() + ")", e);
            }
        }

        private static List<PublicKey> collectOrdinaryKeys(List<KnownHostEntry> entries, HostAndPort target)
        {
            List<PublicKey> keys = new ArrayList<>();
            for (KnownHostEntry entry : entries) {
                if (!isOrdinaryMarker(entry.getMarker())) {
                    continue;
                }
                if (matchesTarget(entry, target)) {
                    resolvePublicKey(entry).ifPresent(keys::add);
                }
            }
            return keys;
        }

        private static boolean isRevoked(List<KnownHostEntry> entries, HostAndPort target, PublicKey serverKey)
        {
            for (KnownHostEntry entry : entries) {
                if (!"revoked".equalsIgnoreCase(entry.getMarker())) {
                    continue;
                }
                if (!matchesTarget(entry, target)) {
                    continue;
                }
                Optional<PublicKey> knownKey = resolvePublicKey(entry);
                if (knownKey.isPresent() && KeyUtils.compareKeys(knownKey.orElseThrow(), serverKey)) {
                    return true;
                }
            }
            return false;
        }

        private static MatchOutcome matchOrdinaryEntries(List<KnownHostEntry> entries, HostAndPort target, PublicKey serverKey)
        {
            boolean matchedHost = false;
            for (KnownHostEntry entry : entries) {
                if (!isOrdinaryMarker(entry.getMarker())) {
                    continue;
                }
                if (!matchesTarget(entry, target)) {
                    continue;
                }
                Optional<PublicKey> knownKey = resolvePublicKey(entry);
                if (knownKey.isEmpty()) {
                    continue;
                }
                matchedHost = true;
                if (KeyUtils.compareKeys(knownKey.orElseThrow(), serverKey)) {
                    return MatchOutcome.MATCH;
                }
            }
            return matchedHost ? MatchOutcome.MISMATCH : MatchOutcome.UNKNOWN;
        }

        private static boolean matchesTarget(KnownHostEntry entry, HostAndPort target)
        {
            byte[] ipv6Bytes = parseIpv6Bytes(target.host());
            if (ipv6Bytes == null) {
                return entry.isHostMatch(target.host(), target.port());
            }
            // for IPv6 targets, test canonical compressed and expanded forms against hashed entries and semantic IPv6 equality for plain entries
            Set<String> candidates = ipv6Candidates(target.host(), ipv6Bytes);
            if (entry.getHashedEntry() != null) {
                for (String candidate : candidates) {
                    if (entry.isHostMatch(candidate, target.port())) {
                        return true;
                    }
                }
                return false;
            }
            String patternsField = extractHostPatternsField(entry.getConfigLine());
            if (patternsField == null) {
                for (String candidate : candidates) {
                    if (entry.isHostMatch(candidate, target.port())) {
                        return true;
                    }
                }
                return false;
            }
            boolean matched = false;
            for (String rawPattern : Splitter.on(',').omitEmptyStrings().split(patternsField)) {
                boolean negated = rawPattern.startsWith("!");
                String pattern = negated ? rawPattern.substring(1) : rawPattern;
                boolean patternMatches = matchesIpv6Pattern(pattern, ipv6Bytes, target.port(), candidates);
                if (patternMatches) {
                    if (negated) {
                        return false;
                    }
                    matched = true;
                }
            }
            return matched;
        }

        private static boolean matchesIpv6Pattern(String pattern, byte[] targetBytes, int targetPort, Set<String> candidates)
        {
            HostAndPort parsed = parseKnownHostPattern(pattern);
            if (parsed.port() != targetPort) {
                return false;
            }
            if (parsed.host().indexOf('*') >= 0 || parsed.host().indexOf('?') >= 0) {
                String regex = wildcardToRegex(parsed.host());
                return candidates.stream().anyMatch(candidate -> candidate.matches(regex));
            }
            byte[] patternBytes = parseIpv6Bytes(parsed.host());
            return patternBytes != null && Arrays.equals(targetBytes, patternBytes);
        }

        private static String extractHostPatternsField(String configLine)
        {
            if (configLine == null) {
                return null;
            }
            String trimmed = configLine.trim();
            if (trimmed.isEmpty() || trimmed.startsWith("#")) {
                return null;
            }
            int index = 0;
            if (trimmed.startsWith("@")) {
                while (index < trimmed.length() && !Character.isWhitespace(trimmed.charAt(index))) {
                    index++;
                }
                while (index < trimmed.length() && Character.isWhitespace(trimmed.charAt(index))) {
                    index++;
                }
            }
            int start = index;
            while (index < trimmed.length() && !Character.isWhitespace(trimmed.charAt(index))) {
                index++;
            }
            return start < index ? trimmed.substring(start, index) : null;
        }

        private static HostAndPort parseKnownHostPattern(String pattern)
        {
            if (pattern.startsWith("[")) {
                int closingBracket = pattern.indexOf(']');
                if (closingBracket > 1) {
                    String host = pattern.substring(1, closingBracket);
                    int port = 22;
                    if (closingBracket + 2 <= pattern.length() && pattern.charAt(closingBracket + 1) == ':') {
                        try {
                            port = Integer.parseInt(pattern.substring(closingBracket + 2));
                        }
                        catch (NumberFormatException _) {
                            port = -1;
                        }
                    }
                    return new HostAndPort(host, port);
                }
            }
            return new HostAndPort(pattern, 22);
        }

        private static String wildcardToRegex(String pattern)
        {
            StringBuilder regex = new StringBuilder();
            for (int i = 0; i < pattern.length(); i++) {
                char c = pattern.charAt(i);
                switch (c) {
                    case '*' -> regex.append(".*");
                    case '?' -> regex.append('.');
                    case '.', '\\', '+', '(', ')', '[', ']', '{', '}', '^', '$', '|' -> regex.append('\\').append(c);
                    default -> regex.append(c);
                }
            }
            return regex.toString();
        }

        private static byte[] parseIpv6Bytes(String host)
        {
            String bare = stripBrackets(host);
            if (!bare.contains(":")) {
                return null;
            }
            // strip optional zone index (for example fe80::1%eth0) before parsing literal
            int zoneIndex = bare.indexOf('%');
            String literal = zoneIndex >= 0 ? bare.substring(0, zoneIndex) : bare;
            try {
                InetAddress address = InetAddress.ofLiteral(literal);
                return address instanceof Inet6Address ? address.getAddress() : null;
            }
            catch (IllegalArgumentException _) {
                return null;
            }
        }

        private static Set<String> ipv6Candidates(String rawHost, byte[] ipv6Bytes)
        {
            Set<String> candidates = new LinkedHashSet<>();
            candidates.add(stripBrackets(rawHost));
            candidates.add(formatCompressedIpv6(ipv6Bytes));
            candidates.add(formatExpandedIpv6(ipv6Bytes));
            return candidates;
        }

        private static String formatExpandedIpv6(byte[] bytes)
        {
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < 16; i += 2) {
                if (i > 0) {
                    sb.append(':');
                }
                int group = ((bytes[i] & 0xFF) << 8) | (bytes[i + 1] & 0xFF);
                sb.append(Integer.toHexString(group));
            }
            return sb.toString();
        }

        private static String formatCompressedIpv6(byte[] bytes)
        {
            int[] groups = new int[8];
            for (int i = 0; i < 8; i++) {
                groups[i] = ((bytes[i * 2] & 0xFF) << 8) | (bytes[i * 2 + 1] & 0xFF);
            }
            // RFC 5952: compress the longest run of two or more consecutive zero groups (leftmost wins ties)
            int bestStart = -1;
            int bestLen = 1;
            int currentStart = -1;
            int currentLen = 0;
            for (int i = 0; i < 8; i++) {
                if (groups[i] == 0) {
                    if (currentStart == -1) {
                        currentStart = i;
                        currentLen = 1;
                    }
                    else {
                        currentLen++;
                    }
                    if (currentLen > bestLen) {
                        bestStart = currentStart;
                        bestLen = currentLen;
                    }
                }
                else {
                    currentStart = -1;
                    currentLen = 0;
                }
            }
            StringBuilder sb = new StringBuilder();
            int i = 0;
            while (i < 8) {
                if (i == bestStart) {
                    sb.append("::");
                    i += bestLen;
                    continue;
                }
                if (i > 0 && i != bestStart + bestLen) {
                    sb.append(':');
                }
                sb.append(Integer.toHexString(groups[i]));
                i++;
            }
            return sb.toString();
        }

        private static boolean isOrdinaryMarker(String marker)
        {
            // ignore @cert-authority and any unknown markers instead of treating them as ordinary host keys
            return marker == null || marker.isEmpty();
        }

        private static Optional<PublicKey> resolvePublicKey(KnownHostEntry entry)
        {
            if (entry.getKeyEntry() == null) {
                return Optional.empty();
            }
            try {
                return Optional.ofNullable(entry.getKeyEntry().resolvePublicKey(null, null, null));
            }
            catch (IOException | GeneralSecurityException _) {
                return Optional.empty();
            }
        }

        private static Optional<HostAndPort> resolveRequestedHost(String connectAddress, InetSocketAddress remoteAddress)
        {
            int defaultPort = remoteAddress == null ? 22 : remoteAddress.getPort();
            if (connectAddress != null && !connectAddress.isEmpty()) {
                return Optional.of(parseConnectAddress(connectAddress, defaultPort));
            }
            if (remoteAddress != null && remoteAddress.getHostString() != null && !remoteAddress.getHostString().isEmpty()) {
                return Optional.of(new HostAndPort(stripBrackets(remoteAddress.getHostString()), remoteAddress.getPort()));
            }
            return Optional.empty();
        }

        private static Optional<HostAndPort> resolveIpAddress(InetSocketAddress remoteAddress, Optional<HostAndPort> requested)
        {
            if (remoteAddress == null || remoteAddress.getAddress() == null) {
                return Optional.empty();
            }
            String ip = stripBrackets(remoteAddress.getAddress().getHostAddress());
            int port = remoteAddress.getPort();
            if (requested.isPresent() && requested.orElseThrow().port() == port) {
                String requestedHost = requested.orElseThrow().host();
                if (requestedHost.equalsIgnoreCase(ip)) {
                    return Optional.empty();
                }
                byte[] requestedIpv6 = parseIpv6Bytes(requestedHost);
                byte[] resolvedIpv6 = parseIpv6Bytes(ip);
                if (requestedIpv6 != null && resolvedIpv6 != null && Arrays.equals(requestedIpv6, resolvedIpv6)) {
                    return Optional.empty();
                }
            }
            return Optional.of(new HostAndPort(ip, port));
        }

        private static HostAndPort parseConnectAddress(String connectAddress, int defaultPort)
        {
            if (connectAddress.startsWith("[")) {
                int closingBracket = connectAddress.indexOf(']');
                if (closingBracket > 1) {
                    String host = connectAddress.substring(1, closingBracket);
                    int port = defaultPort;
                    if (closingBracket + 2 <= connectAddress.length() && connectAddress.charAt(closingBracket + 1) == ':') {
                        try {
                            port = Integer.parseInt(connectAddress.substring(closingBracket + 2));
                        }
                        catch (NumberFormatException _) {
                            // keep defaultPort
                        }
                    }
                    return new HostAndPort(host, port);
                }
            }
            int firstColon = connectAddress.indexOf(':');
            int lastColon = connectAddress.lastIndexOf(':');
            // single colon separates hostname:port; multiple colons indicate a bare IPv6 literal
            if (firstColon > 0 && firstColon == lastColon) {
                try {
                    return new HostAndPort(
                            connectAddress.substring(0, firstColon),
                            Integer.parseInt(connectAddress.substring(firstColon + 1)));
                }
                catch (NumberFormatException _) {
                    // fall through
                }
            }
            return new HostAndPort(stripBrackets(connectAddress), defaultPort);
        }

        private static String stripBrackets(String host)
        {
            return host.startsWith("[") && host.endsWith("]") && host.length() > 2
                    ? host.substring(1, host.length() - 1)
                    : host;
        }

        private enum MatchOutcome
        {
            MATCH,
            MISMATCH,
            UNKNOWN,
        }

        private record HostAndPort(String host, int port) {}
    }
}
