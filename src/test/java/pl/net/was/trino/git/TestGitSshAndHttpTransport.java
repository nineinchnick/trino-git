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
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import io.airlift.units.Duration;
import io.trino.Session;
import io.trino.testing.DistributedQueryRunner;
import org.apache.sshd.common.NamedResource;
import org.apache.sshd.common.config.keys.FilePasswordProvider;
import org.apache.sshd.common.config.keys.KeyUtils;
import org.apache.sshd.common.config.keys.PublicKeyEntry;
import org.apache.sshd.common.keyprovider.KeyPairProvider;
import org.apache.sshd.common.util.security.SecurityUtils;
import org.apache.sshd.server.SshServer;
import org.apache.sshd.server.command.AbstractCommandSupport;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.lib.StoredConfig;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevWalk;
import org.eclipse.jgit.transport.PacketLineOut;
import org.eclipse.jgit.transport.RefAdvertiser;
import org.eclipse.jgit.transport.UploadPack;
import org.eclipse.jgit.transport.sshd.ServerKeyDatabase;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.PublicKey;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.GZIPInputStream;

import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static pl.net.was.trino.git.GitErrorCode.GIT_AUTHENTICATION_ERROR;
import static pl.net.was.trino.git.GitErrorCode.GIT_CLONE_ERROR;

public class TestGitSshAndHttpTransport
{
    @Test
    public void testSshAuthKnownHostsAndPartialClone(@TempDir Path tempDir)
            throws Exception
    {
        GitRepositoryManager.isolateFromHostGitConfig();
        Path source = tempDir.resolve("source");
        RevCommit first;
        RevCommit second;
        ObjectId blobId;
        try (Git git = Git.init().setDirectory(source.toFile()).setInitialBranch("main").call()) {
            Files.writeString(source.resolve("a.txt"), "alpha\n");
            Files.writeString(source.resolve(".mailmap"), "Mapped <mapped@example.com> <orig@example.com>\n");
            git.add().addFilepattern("a.txt").addFilepattern(".mailmap").call();
            first = git.commit().setMessage("first").setSign(false).call();

            Files.writeString(source.resolve("b.txt"), "beta-content-for-filter-test\n");
            git.add().addFilepattern("b.txt").call();
            second = git.commit().setMessage("second").setSign(false).call();
            blobId = git.getRepository().resolve(second.getName() + ":b.txt");

            StoredConfig config = git.getRepository().getConfig();
            config.setBoolean("uploadpack", null, "allowFilter", true);
            config.save();
        }

        // generate unencrypted and passphrase-protected OpenSSH ed25519 keys
        Path plainKey = tempDir.resolve("id_ed25519_plain");
        Path encryptedKey = tempDir.resolve("id_ed25519_encrypted");
        generateSshKey(plainKey, "");
        generateSshKey(encryptedKey, "key-secret-pass");
        PublicKey plainPublicKey = loadPublicKey(plainKey, "");
        PublicKey encryptedPublicKey = loadPublicKey(encryptedKey, "key-secret-pass");

        KeyPairGenerator rsaGen = KeyPairGenerator.getInstance("RSA");
        rsaGen.initialize(2048);
        KeyPair serverHostKey = rsaGen.generateKeyPair();
        KeyPair otherHostKey = rsaGen.generateKeyPair();

        try (Repository serverRepo = Git.open(source.toFile()).getRepository();
                SshServer sshServer = startGitSshServer(serverRepo, serverHostKey, List.of(plainPublicKey, encryptedPublicKey))) {
            int port = sshServer.getPort();
            URI sshUrl = URI.create("ssh://git@127.0.0.1:" + port + "/repo.git");
            URI localhostSshUrl = URI.create("ssh://git@localhost:" + port + "/repo.git");

            Path validKnownHosts = tempDir.resolve("known_hosts_valid");
            Files.writeString(validKnownHosts, formatKnownHostLine("127.0.0.1", port, serverHostKey.getPublic()));

            Path wrongKnownHosts = tempDir.resolve("known_hosts_wrong");
            Files.writeString(wrongKnownHosts, formatKnownHostLine("127.0.0.1", port, otherHostKey.getPublic()));

            // include BOTH a trusted entry and a @revoked entry so ignoring @revoked would falsely pass
            Path revokedKnownHosts = tempDir.resolve("known_hosts_revoked");
            Files.writeString(revokedKnownHosts,
                    formatKnownHostLine("127.0.0.1", port, serverHostKey.getPublic())
                            + "@revoked " + formatKnownHostLine("127.0.0.1", port, serverHostKey.getPublic()));

            // conflicting hostname entry + matching IP entry must still reject when connecting to localhost
            Path conflictingHostKnownHosts = tempDir.resolve("known_hosts_conflicting_host");
            Files.writeString(conflictingHostKnownHosts,
                    formatKnownHostLine("localhost", port, otherHostKey.getPublic())
                            + formatKnownHostLine("127.0.0.1", port, serverHostKey.getPublic()));

            // @cert-authority marker must not be accepted as an ordinary host key
            Path certAuthorityKnownHosts = tempDir.resolve("known_hosts_ca");
            Files.writeString(certAuthorityKnownHosts, "@cert-authority " + formatKnownHostLine("127.0.0.1", port, serverHostKey.getPublic()));

            // hashed |1|... known_hosts entry for [127.0.0.1]:port
            Path hashedKnownHosts = tempDir.resolve("known_hosts_hashed");
            Files.writeString(hashedKnownHosts, formatHashedKnownHostLine("[127.0.0.1]:" + port, serverHostKey.getPublic()));

            // wrong port entry must not match
            Path wrongPortKnownHosts = tempDir.resolve("known_hosts_wrong_port");
            Files.writeString(wrongPortKnownHosts, formatKnownHostLine("127.0.0.1", port + 1, serverHostKey.getPublic()));

            // 1. file private key + strict known_hosts succeeds
            try (AutoCloseableManager manager = new AutoCloseableManager(new GitConfig()
                    .setUrl(sshUrl)
                    .setSshPrivateKeyPath(plainKey.toFile())
                    .setSshKnownHostsPath(validKnownHosts.toFile())
                    .setSshStrictHostKeyChecking(true)
                    .setCacheDirectory(tempDir.resolve("cache-file-key").toFile()))) {
                Repository repo = manager.get().getRepository("default", Snapshot.latest(0)).getRepository();
                assertThat(countCommits(repo)).isEqualTo(2);
            }

            // 2. inline PEM private key + hashed known_hosts entry succeeds
            String inlineKeyContent = Files.readString(plainKey);
            try (AutoCloseableManager manager = new AutoCloseableManager(new GitConfig()
                    .setUrl(sshUrl)
                    .setSshPrivateKey(inlineKeyContent)
                    .setSshKnownHostsPath(hashedKnownHosts.toFile())
                    .setCacheDirectory(tempDir.resolve("cache-inline-hashed").toFile()))) {
                Repository repo = manager.get().getRepository("default", Snapshot.latest(0)).getRepository();
                assertThat(countCommits(repo)).isEqualTo(2);
            }

            // 3. passphrase-encrypted key succeeds with correct passphrase and fails with wrong passphrase
            try (AutoCloseableManager manager = new AutoCloseableManager(new GitConfig()
                    .setUrl(sshUrl)
                    .setSshPrivateKeyPath(encryptedKey.toFile())
                    .setSshPassphrase("key-secret-pass")
                    .setSshKnownHostsPath(validKnownHosts.toFile())
                    .setCacheDirectory(tempDir.resolve("cache-enc-ok").toFile()))) {
                Repository repo = manager.get().getRepository("default", Snapshot.latest(0)).getRepository();
                assertThat(countCommits(repo)).isEqualTo(2);
            }
            try (AutoCloseableManager manager = new AutoCloseableManager(new GitConfig()
                    .setUrl(sshUrl)
                    .setSshPrivateKeyPath(encryptedKey.toFile())
                    .setSshPassphrase("wrong-pass")
                    .setSshKnownHostsPath(validKnownHosts.toFile())
                    .setCacheDirectory(tempDir.resolve("cache-enc-bad").toFile()))) {
                assertTrinoExceptionThrownBy(() -> manager.get().getRepository("default", Snapshot.latest(0)))
                        .hasErrorCode(GIT_AUTHENTICATION_ERROR);
            }

            // 4. strict host key checking rejects unknown, mismatched, @revoked (even alongside trusted), conflicting hostname, @cert-authority, and wrong port
            for (Map.Entry<String, Path> rejectedCase : Map.of(
                    "unknown", tempDir.resolve("no-known-hosts-file-unused"),
                    "mismatch", wrongKnownHosts,
                    "revoked", revokedKnownHosts,
                    "ca", certAuthorityKnownHosts,
                    "wrong-port", wrongPortKnownHosts).entrySet()) {
                GitConfig config = new GitConfig()
                        .setUrl(sshUrl)
                        .setSshPrivateKeyPath(plainKey.toFile())
                        .setSshStrictHostKeyChecking(true)
                        .setCacheDirectory(tempDir.resolve("cache-reject-" + rejectedCase.getKey()).toFile());
                if (!"unknown".equals(rejectedCase.getKey())) {
                    config.setSshKnownHostsPath(rejectedCase.getValue().toFile());
                }
                try (AutoCloseableManager manager = new AutoCloseableManager(config)) {
                    assertTrinoExceptionThrownBy(() -> manager.get().getRepository("default", Snapshot.latest(0)))
                            .hasErrorCode(GIT_CLONE_ERROR);
                }
            }
            try (AutoCloseableManager manager = new AutoCloseableManager(new GitConfig()
                    .setUrl(localhostSshUrl)
                    .setSshPrivateKeyPath(plainKey.toFile())
                    .setSshKnownHostsPath(conflictingHostKnownHosts.toFile())
                    .setSshStrictHostKeyChecking(true)
                    .setCacheDirectory(tempDir.resolve("cache-reject-conflicting-host").toFile()))) {
                assertTrinoExceptionThrownBy(() -> manager.get().getRepository("default", Snapshot.latest(0)))
                        .hasErrorCode(GIT_CLONE_ERROR);
            }

            // 5. strict=false without known_hosts accepts unknown server host key, but still rejects mismatch
            try (AutoCloseableManager manager = new AutoCloseableManager(new GitConfig()
                    .setUrl(sshUrl)
                    .setSshPrivateKeyPath(plainKey.toFile())
                    .setSshStrictHostKeyChecking(false)
                    .setCacheDirectory(tempDir.resolve("cache-non-strict").toFile()))) {
                Repository repo = manager.get().getRepository("default", Snapshot.latest(0)).getRepository();
                assertThat(countCommits(repo)).isEqualTo(2);
            }
            try (AutoCloseableManager manager = new AutoCloseableManager(new GitConfig()
                    .setUrl(sshUrl)
                    .setSshPrivateKeyPath(plainKey.toFile())
                    .setSshKnownHostsPath(wrongKnownHosts.toFile())
                    .setSshStrictHostKeyChecking(false)
                    .setCacheDirectory(tempDir.resolve("cache-non-strict-mismatch").toFile()))) {
                assertTrinoExceptionThrownBy(() -> manager.get().getRepository("default", Snapshot.latest(0)))
                        .hasErrorCode(GIT_CLONE_ERROR);
            }

            // 6. partial_clone with cloneDepth=1 fetches only the latest commit
            try (AutoCloseableManager manager = new AutoCloseableManager(new GitConfig()
                    .setUrl(sshUrl)
                    .setSshPrivateKeyPath(plainKey.toFile())
                    .setSshKnownHostsPath(validKnownHosts.toFile())
                    .setCloneMode(RepositoryMode.PARTIAL_CLONE)
                    .setCloneDepth(1)
                    .setCacheDirectory(tempDir.resolve("cache-shallow").toFile()))) {
                Repository repo = manager.get().getRepository("default", Snapshot.latest(0)).getRepository();
                assertThat(countCommits(repo)).isEqualTo(1);
                assertThat(repo.getObjectDatabase().has(second)).isTrue();
                assertThat(repo.getObjectDatabase().has(first)).isFalse();
            }

            // 7. partial_clone with filter=blob:none omits blobs on initial clone AND subsequent refresh, and rejects unsupported SQL tables cleanly
            Path bloblessCache = tempDir.resolve("cache-blobless");
            try (AutoCloseableManager manager = new AutoCloseableManager(new GitConfig()
                    .setUrl(sshUrl)
                    .setSshPrivateKeyPath(plainKey.toFile())
                    .setSshKnownHostsPath(validKnownHosts.toFile())
                    .setCloneMode(RepositoryMode.PARTIAL_CLONE)
                    .setFilter("blob:none")
                    .setFetchInterval(new Duration(0, SECONDS))
                    .setCacheDirectory(bloblessCache.toFile()))) {
                Repository repo = manager.get().getRepository("default", Snapshot.latest(0)).getRepository();
                assertThat(countCommits(repo)).isEqualTo(2);
                assertThat(repo.getObjectDatabase().has(second)).isTrue();
                assertThat(repo.getObjectDatabase().has(blobId)).isFalse();

                // add a third commit upstream and refresh the partial clone
                RevCommit third;
                ObjectId thirdBlobId;
                try (Git sourceGit = Git.open(source.toFile())) {
                    Files.writeString(source.resolve("c.txt"), "gamma-blob-omitted\n");
                    sourceGit.add().addFilepattern("c.txt").call();
                    third = sourceGit.commit().setMessage("third").setSign(false).call();
                    thirdBlobId = sourceGit.getRepository().resolve(third.getName() + ":c.txt");
                }
                Repository refreshed = manager.get().getRepository("default", Snapshot.latest(1)).getRepository();
                assertThat(countCommits(refreshed)).isEqualTo(3);
                assertThat(refreshed.getObjectDatabase().has(third)).isTrue();
                assertThat(refreshed.getObjectDatabase().has(thirdBlobId)).isFalse();
            }

            // verify SQL queries on blob:none, shallow, and local_direct partial/shallow repos enforce all protections
            Path shallowCache = tempDir.resolve("cache-shallow");
            Path bloblessRepoDir = bloblessCache.resolve(
                    new GitConfig()
                            .setUrl(sshUrl)
                            .setSshPrivateKeyPath(plainKey.toFile())
                            .setSshKnownHostsPath(validKnownHosts.toFile())
                            .setCloneMode(RepositoryMode.PARTIAL_CLONE)
                            .setFilter("blob:none")
                            .getRepositorySpecs()
                            .get("default")
                            .repositoryKey());
            Path shallowRepoDir = shallowCache.resolve(
                    new GitConfig()
                            .setUrl(sshUrl)
                            .setSshPrivateKeyPath(plainKey.toFile())
                            .setSshKnownHostsPath(validKnownHosts.toFile())
                            .setCloneMode(RepositoryMode.PARTIAL_CLONE)
                            .setCloneDepth(1)
                            .getRepositorySpecs()
                            .get("default")
                            .repositoryKey());
            Path partialReposFile = tempDir.resolve("partial-sql-repos.json");
            Files.writeString(partialReposFile,
                    """
                    {
                      "credentials": {
                        "ssh_creds": {
                          "sshPrivateKeyPath": "%s",
                          "sshKnownHostsPath": "%s",
                          "sshStrictHostKeyChecking": true
                        }
                      },
                      "repositories": {
                        "blobless": {
                          "url": "%s",
                          "credentials": "ssh_creds",
                          "mode": "partial_clone",
                          "filter": "blob:none"
                        },
                        "shallow": {
                          "url": "%s",
                          "credentials": "ssh_creds",
                          "mode": "partial_clone",
                          "cloneDepth": 1
                        },
                        "local_blobless": {
                          "url": "%s",
                          "mode": "local_direct"
                        },
                        "local_shallow": {
                          "url": "%s",
                          "mode": "local_direct"
                        }
                      }
                    }
                    """.formatted(plainKey, validKnownHosts, sshUrl, sshUrl, bloblessRepoDir.toUri(), shallowRepoDir.toUri()));

            Session session = testSessionBuilder().setCatalog("git").setSchema("blobless").build();
            try (DistributedQueryRunner queryRunner = DistributedQueryRunner.builder(session).setWorkerCount(0).build()) {
                queryRunner.installPlugin(new GitPlugin());
                queryRunner.createCatalog("git", "git", Map.of(
                        "git.repositories-file", partialReposFile.toString(),
                        "git.allowed-schemes", "ssh,file",
                        "git.cache-directory", tempDir.resolve("cache-blobless-sql").toString()));
                assertThat(queryRunner.execute("SELECT count(*) FROM git.blobless.commits").getOnlyValue()).isEqualTo(3L);
                assertThat(queryRunner.execute("SELECT count(*) FROM git.blobless.branches").getOnlyValue()).isEqualTo(1L);
                assertThat(queryRunner.execute("SELECT count(*) FROM git.blobless.trees WHERE path_name = 'c.txt'").getOnlyValue()).isEqualTo(1L);
                assertThatThrownBy(() -> queryRunner.execute("SELECT count(*) FROM git.blobless.objects"))
                        .hasMessageContaining("not supported on filtered partial clone");
                assertThatThrownBy(() -> queryRunner.execute("SELECT count(*) FROM git.blobless.diff_stats"))
                        .hasMessageContaining("not supported on filtered partial clone");
                assertThatThrownBy(() -> queryRunner.execute("SELECT count(*) FROM git.blobless.commit_stats"))
                        .hasMessageContaining("not supported on filtered partial clone");
                assertThatThrownBy(() -> queryRunner.execute("SELECT path_name, attributes FROM git.blobless.trees"))
                        .hasMessageContaining("trees.attributes");
                assertThatThrownBy(() -> queryRunner.execute("SELECT * FROM git.blobless.idents"))
                        .hasMessageContaining(".mailmap");
                assertThatThrownBy(() -> queryRunner.execute("SELECT count(*) FROM git.blobless.diffs"))
                        .hasMessageContaining("not supported on filtered partial clone");
                assertThatThrownBy(() -> queryRunner.execute("SELECT count(*) FROM git.blobless.submodules"))
                        .hasMessageContaining("not supported on filtered partial clone");
                assertThatThrownBy(() -> queryRunner.execute("SELECT count(*) FROM git.blobless.notes"))
                        .hasMessageContaining("not supported on filtered partial clone");
                assertThat(queryRunner.execute("SELECT count(*) FROM git.blobless.files WHERE path = 'c.txt'").getOnlyValue()).isEqualTo(1L);
                assertThatThrownBy(() -> queryRunner.execute("SELECT path, contents FROM git.blobless.files"))
                        .hasMessageContaining("files.contents");

                // depth-only shallow clone allows commits/objects/trees but rejects diff_stats, commit_stats, and diffs
                assertThat(queryRunner.execute("SELECT count(*) FROM git.shallow.commits").getOnlyValue()).isEqualTo(1L);
                assertThatThrownBy(() -> queryRunner.execute("SELECT count(*) FROM git.shallow.diff_stats"))
                        .hasMessageContaining("not supported on shallow clone");
                assertThatThrownBy(() -> queryRunner.execute("SELECT count(*) FROM git.shallow.commit_stats"))
                        .hasMessageContaining("not supported on shallow clone");
                assertThatThrownBy(() -> queryRunner.execute("SELECT count(*) FROM git.shallow.diffs"))
                        .hasMessageContaining("not supported on shallow clone");

                // local_direct pointing at existing blobless or shallow clones enforces the same SQL protections
                assertThat(queryRunner.execute("SELECT count(*) FROM git.local_blobless.commits").getOnlyValue()).isEqualTo(3L);
                assertThatThrownBy(() -> queryRunner.execute("SELECT count(*) FROM git.local_blobless.objects"))
                        .hasMessageContaining("not supported on filtered partial clone");
                assertThatThrownBy(() -> queryRunner.execute("SELECT path_name, attributes FROM git.local_blobless.trees"))
                        .hasMessageContaining("trees.attributes");
                assertThat(queryRunner.execute("SELECT count(*) FROM git.local_shallow.commits").getOnlyValue()).isEqualTo(1L);
                assertThatThrownBy(() -> queryRunner.execute("SELECT count(*) FROM git.local_shallow.diff_stats"))
                        .hasMessageContaining("not supported on shallow clone");
            }
        }
    }

    @Test
    public void testStrictKnownHostsIpv6AndPortMatching(@TempDir Path tempDir)
            throws Exception
    {
        KeyPairGenerator rsaGen = KeyPairGenerator.getInstance("RSA");
        rsaGen.initialize(2048);
        KeyPair key = rsaGen.generateKeyPair();

        Path expandedKnownHosts = tempDir.resolve("known_hosts_ipv6_expanded");
        Files.writeString(expandedKnownHosts, formatKnownHostLine("0:0:0:0:0:0:0:1", 2222, key.getPublic()));

        Path compressedKnownHosts = tempDir.resolve("known_hosts_ipv6_compressed");
        Files.writeString(compressedKnownHosts, formatKnownHostLine("::1", 2222, key.getPublic()));

        Path revokedCompressedKnownHosts = tempDir.resolve("known_hosts_ipv6_revoked");
        Files.writeString(revokedCompressedKnownHosts,
                formatKnownHostLine("0:0:0:0:0:0:0:1", 2222, key.getPublic())
                        + "@revoked " + formatKnownHostLine("::1", 2222, key.getPublic()));

        Path hashedCompressedKnownHosts = tempDir.resolve("known_hosts_ipv6_hashed");
        Files.writeString(hashedCompressedKnownHosts, formatHashedKnownHostLine("[::1]:2222", key.getPublic()));

        ServerKeyDatabase.Configuration strictConfig = new ServerKeyDatabase.Configuration()
        {
            @Override
            public List<String> getUserKnownHostsFiles()
            {
                return List.of();
            }

            @Override
            public List<String> getGlobalKnownHostsFiles()
            {
                return List.of();
            }

            @Override
            public boolean getHashKnownHosts()
            {
                return false;
            }

            @Override
            public StrictHostKeyChecking getStrictHostKeyChecking()
            {
                return StrictHostKeyChecking.REQUIRE_MATCH;
            }

            @Override
            public String getUsername()
            {
                return "git";
            }
        };

        InetAddress ipv6Loopback = InetAddress.getByAddress(new byte[] {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1});
        // expanded file entry matches compressed request on port 2222, rejects port 2223
        GitSshSessionFactory.StrictKnownHostsDatabase expandedDb = new GitSshSessionFactory.StrictKnownHostsDatabase(Optional.of(expandedKnownHosts), true);
        assertThat(expandedDb.accept("[::1]:2222", new InetSocketAddress(ipv6Loopback, 2222), key.getPublic(), strictConfig, null))
                .isTrue();
        assertThat(expandedDb.accept("[::1]:2223", new InetSocketAddress(ipv6Loopback, 2223), key.getPublic(), strictConfig, null))
                .isFalse();

        // compressed file entry [::1]:2222 matches both compressed and expanded requests
        GitSshSessionFactory.StrictKnownHostsDatabase compressedDb = new GitSshSessionFactory.StrictKnownHostsDatabase(Optional.of(compressedKnownHosts), true);
        assertThat(compressedDb.accept("[0:0:0:0:0:0:0:1]:2222", new InetSocketAddress(ipv6Loopback, 2222), key.getPublic(), strictConfig, null))
                .isTrue();
        assertThat(compressedDb.accept("[::1]:2222", new InetSocketAddress(ipv6Loopback, 2222), key.getPublic(), strictConfig, null))
                .isTrue();

        // compressed @revoked [::1]:2222 overrides trusted expanded entry
        GitSshSessionFactory.StrictKnownHostsDatabase revokedDb = new GitSshSessionFactory.StrictKnownHostsDatabase(Optional.of(revokedCompressedKnownHosts), true);
        assertThat(revokedDb.accept("[0:0:0:0:0:0:0:1]:2222", new InetSocketAddress(ipv6Loopback, 2222), key.getPublic(), strictConfig, null))
                .isFalse();

        // hashed compressed [::1]:2222 entry matches expanded request
        GitSshSessionFactory.StrictKnownHostsDatabase hashedDb = new GitSshSessionFactory.StrictKnownHostsDatabase(Optional.of(hashedCompressedKnownHosts), true);
        assertThat(hashedDb.accept("[0:0:0:0:0:0:0:1]:2222", new InetSocketAddress(ipv6Loopback, 2222), key.getPublic(), strictConfig, null))
                .isTrue();
    }

    @Test
    public void testHttpsCustomTruststoreSslVerifyDisabledAndPlaintextHttp(@TempDir Path tempDir)
            throws Exception
    {
        GitRepositoryManager.isolateFromHostGitConfig();
        Path source = tempDir.resolve("source");
        TestGitClient.setupRepo(source);

        Path keystorePath = tempDir.resolve("server.p12");
        Path certPath = tempDir.resolve("server.cer");
        Path truststorePath = tempDir.resolve("truststore.p12");
        generateSelfSignedKeystoreAndTruststore(keystorePath, certPath, truststorePath, "changeit");

        KeyStore keyStore = KeyStore.getInstance(keystorePath.toFile(), "changeit".toCharArray());
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(keyStore, "changeit".toCharArray());
        SSLContext sslContext = SSLContext.getInstance("TLS");
        sslContext.init(kmf.getKeyManagers(), null, null);

        try (Repository serverRepo = Git.open(source.toFile()).getRepository()) {
            HttpsServer httpsServer = HttpsServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
            httpsServer.setHttpsConfigurator(new HttpsConfigurator(sslContext));
            httpsServer.createContext("/repo.git", exchange -> handleSmartHttpGit(exchange, serverRepo, Optional.empty()));
            httpsServer.start();
            try {
                HttpServer httpServer = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
                httpServer.createContext("/repo.git", exchange -> handleSmartHttpGit(exchange, serverRepo, Optional.empty()));
                httpServer.createContext("/redirect.git", exchange -> {
                    exchange.getResponseHeaders().set("Location", "http://127.0.0.1:" + httpServer.getAddress().getPort() + "/repo.git/info/refs?service=git-upload-pack");
                    exchange.sendResponseHeaders(302, -1);
                    exchange.close();
                });
                httpServer.start();
                try {
                    URI httpsUrl = URI.create("https://localhost:" + httpsServer.getAddress().getPort() + "/repo.git");
                    URI httpUrl = URI.create("http://127.0.0.1:" + httpServer.getAddress().getPort() + "/repo.git");
                    URI redirectUrl = URI.create("http://127.0.0.1:" + httpServer.getAddress().getPort() + "/redirect.git");

                    // default ssl-verify=true rejects self-signed certificate
                    try (AutoCloseableManager manager = new AutoCloseableManager(new GitConfig()
                            .setUrl(httpsUrl)
                            .setCacheDirectory(tempDir.resolve("cache-untrusted").toFile()))) {
                        assertTrinoExceptionThrownBy(() -> manager.get().getRepository("default", Snapshot.latest(0)))
                                .hasErrorCode(GIT_CLONE_ERROR);
                    }

                    // custom truststore with ssl-verify=true succeeds on HTTPS AND does not break plaintext HTTP repos
                    try (AutoCloseableManager manager = new AutoCloseableManager(new GitConfig()
                            .setUrl(httpsUrl)
                            .setRepositories(List.of("plain=" + httpUrl))
                            .setAllowedSchemes(Set.of("https", "http"))
                            .setHttpSslVerify(true)
                            .setHttpSslTruststorePath(truststorePath.toFile())
                            .setHttpSslTruststorePassword("changeit")
                            .setCacheDirectory(tempDir.resolve("cache-trusted").toFile()))) {
                        assertThat(countCommits(manager.get().getRepository("default", Snapshot.latest(0)).getRepository())).isEqualTo(2);
                        assertThat(countCommits(manager.get().getRepository("plain", Snapshot.latest(0)).getRepository())).isEqualTo(2);
                    }

                    // ssl-verify=false succeeds without truststore on HTTPS AND plaintext HTTP
                    try (AutoCloseableManager manager = new AutoCloseableManager(new GitConfig()
                            .setUrl(httpsUrl)
                            .setRepositories(List.of("plain=" + httpUrl))
                            .setAllowedSchemes(Set.of("https", "http"))
                            .setHttpSslVerify(false)
                            .setCacheDirectory(tempDir.resolve("cache-insecure").toFile()))) {
                        assertThat(countCommits(manager.get().getRepository("default", Snapshot.latest(0)).getRepository())).isEqualTo(2);
                        assertThat(countCommits(manager.get().getRepository("plain", Snapshot.latest(0)).getRepository())).isEqualTo(2);
                    }

                    // HTTP 302 redirect is rejected
                    try (AutoCloseableManager manager = new AutoCloseableManager(new GitConfig()
                            .setUrl(redirectUrl)
                            .setAllowedSchemes(Set.of("http"))
                            .setCacheDirectory(tempDir.resolve("cache-redirect").toFile()))) {
                        assertTrinoExceptionThrownBy(() -> manager.get().getRepository("default", Snapshot.latest(0)))
                                .hasErrorCode(GIT_CLONE_ERROR);
                    }
                }
                finally {
                    httpServer.stop(0);
                }
            }
            finally {
                httpsServer.stop(0);
            }
        }
    }

    @Test
    public void testHttpAndHttpsProxyWithAuthentication(@TempDir Path tempDir)
            throws Exception
    {
        GitRepositoryManager.isolateFromHostGitConfig();
        Path source = tempDir.resolve("source");
        TestGitClient.setupRepo(source);

        Path keystorePath = tempDir.resolve("server.p12");
        Path certPath = tempDir.resolve("server.cer");
        Path truststorePath = tempDir.resolve("truststore.p12");
        generateSelfSignedKeystoreAndTruststore(keystorePath, certPath, truststorePath, "changeit");

        KeyStore keyStore = KeyStore.getInstance(keystorePath.toFile(), "changeit".toCharArray());
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(keyStore, "changeit".toCharArray());
        SSLContext sslContext = SSLContext.getInstance("TLS");
        sslContext.init(kmf.getKeyManagers(), null, null);

        String expectedProxyAuth = "Basic " + Base64.getEncoder().encodeToString("proxy-user:proxy-pass".getBytes(UTF_8));
        AtomicInteger httpProxyHits = new AtomicInteger();

        try (Repository serverRepo = Git.open(source.toFile()).getRepository()) {
            HttpServer backend = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
            backend.createContext("/repo.git", exchange -> handleSmartHttpGit(exchange, serverRepo, Optional.empty()));
            backend.start();
            try {
                HttpServer proxy = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
                proxy.createContext("/", exchange -> {
                    httpProxyHits.incrementAndGet();
                    String proxyAuth = exchange.getRequestHeaders().getFirst("Proxy-Authorization");
                    if (!expectedProxyAuth.equals(proxyAuth)) {
                        exchange.getResponseHeaders().add("Proxy-Authenticate", "Basic realm=\"proxy\"");
                        exchange.sendResponseHeaders(407, -1);
                        exchange.close();
                        return;
                    }
                    forwardHttpRequest(exchange, backend.getAddress().getPort());
                });
                proxy.start();
                try {
                    URI backendUrl = URI.create("http://127.0.0.1:" + backend.getAddress().getPort() + "/repo.git");
                    int proxyPort = proxy.getAddress().getPort();

                    // plaintext HTTP through proxy without credentials -> 407
                    try (AutoCloseableManager manager = new AutoCloseableManager(new GitConfig()
                            .setUrl(backendUrl)
                            .setAllowedSchemes(Set.of("http"))
                            .setHttpProxyHost("127.0.0.1")
                            .setHttpProxyPort(proxyPort)
                            .setCacheDirectory(tempDir.resolve("cache-proxy-unauth").toFile()))) {
                        assertTrinoExceptionThrownBy(() -> manager.get().getRepository("default", Snapshot.latest(0)))
                                .hasErrorCode(GIT_CLONE_ERROR);
                        assertThat(httpProxyHits.get()).isGreaterThan(0);
                    }

                    // plaintext HTTP through proxy with credentials -> succeeds
                    int hitsBefore = httpProxyHits.get();
                    try (AutoCloseableManager manager = new AutoCloseableManager(new GitConfig()
                            .setUrl(backendUrl)
                            .setAllowedSchemes(Set.of("http"))
                            .setHttpProxyHost("127.0.0.1")
                            .setHttpProxyPort(proxyPort)
                            .setHttpProxyUsername("proxy-user")
                            .setHttpProxyPassword("proxy-pass")
                            .setCacheDirectory(tempDir.resolve("cache-proxy-ok").toFile()))) {
                        Repository repo = manager.get().getRepository("default", Snapshot.latest(0)).getRepository();
                        assertThat(countCommits(repo)).isEqualTo(2);
                        assertThat(httpProxyHits.get()).isGreaterThan(hitsBefore);
                    }
                }
                finally {
                    proxy.stop(0);
                }

                // HTTPS through an authenticating HTTP CONNECT tunnel proxy
                HttpsServer httpsBackend = HttpsServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
                httpsBackend.setHttpsConfigurator(new HttpsConfigurator(sslContext));
                httpsBackend.createContext("/repo.git", exchange -> handleSmartHttpGit(exchange, serverRepo, Optional.empty()));
                httpsBackend.start();
                try (AuthenticatingConnectProxy connectProxy = new AuthenticatingConnectProxy(expectedProxyAuth)) {
                    URI httpsUrl = URI.create("https://localhost:" + httpsBackend.getAddress().getPort() + "/repo.git");

                    // without proxy auth -> CONNECT returns 407
                    try (AutoCloseableManager manager = new AutoCloseableManager(new GitConfig()
                            .setUrl(httpsUrl)
                            .setHttpSslTruststorePath(truststorePath.toFile())
                            .setHttpSslTruststorePassword("changeit")
                            .setHttpProxyHost("127.0.0.1")
                            .setHttpProxyPort(connectProxy.port())
                            .setCacheDirectory(tempDir.resolve("cache-https-proxy-unauth").toFile()))) {
                        assertTrinoExceptionThrownBy(() -> manager.get().getRepository("default", Snapshot.latest(0)))
                                .hasErrorCode(GIT_CLONE_ERROR);
                        assertThat(connectProxy.connectAttempts()).isGreaterThan(0);
                    }

                    // with proxy auth -> CONNECT returns 200 and TLS clone succeeds
                    int attemptsBefore = connectProxy.connectAttempts();
                    try (AutoCloseableManager manager = new AutoCloseableManager(new GitConfig()
                            .setUrl(httpsUrl)
                            .setHttpSslTruststorePath(truststorePath.toFile())
                            .setHttpSslTruststorePassword("changeit")
                            .setHttpProxyHost("127.0.0.1")
                            .setHttpProxyPort(connectProxy.port())
                            .setHttpProxyUsername("proxy-user")
                            .setHttpProxyPassword("proxy-pass")
                            .setCacheDirectory(tempDir.resolve("cache-https-proxy-ok").toFile()))) {
                        Repository repo = manager.get().getRepository("default", Snapshot.latest(0)).getRepository();
                        assertThat(countCommits(repo)).isEqualTo(2);
                        assertThat(connectProxy.connectAttempts()).isGreaterThan(attemptsBefore);
                    }
                }
                finally {
                    httpsBackend.stop(0);
                }
            }
            finally {
                backend.stop(0);
            }
        }
    }

    @Test
    public void testPerRepositoryCredentialProfileIsolation(@TempDir Path tempDir)
            throws Exception
    {
        GitRepositoryManager.isolateFromHostGitConfig();
        Path sourceA = tempDir.resolve("source-a");
        Path sourceB = tempDir.resolve("source-b");
        TestGitClient.setupRepo(sourceA);
        try (Git git = Git.init().setDirectory(sourceB.toFile()).setInitialBranch("main").call()) {
            git.commit().setMessage("only-one-b").setAllowEmpty(true).setSign(false).call();
        }

        String authA = "Basic " + Base64.getEncoder().encodeToString("alice:secret-a".getBytes(UTF_8));
        String authB = "Basic " + Base64.getEncoder().encodeToString("bob:secret-b".getBytes(UTF_8));

        try (Repository repoA = Git.open(sourceA.toFile()).getRepository();
                Repository repoB = Git.open(sourceB.toFile()).getRepository()) {
            HttpServer serverA = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
            serverA.createContext("/a.git", exchange -> handleSmartHttpGit(exchange, repoA, Optional.of(authA)));
            serverA.start();
            try {
                HttpServer serverB = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
                serverB.createContext("/b.git", exchange -> handleSmartHttpGit(exchange, repoB, Optional.of(authB)));
                serverB.start();
                try {
                    URI urlA = URI.create("http://localhost:" + serverA.getAddress().getPort() + "/a.git");
                    URI urlB = URI.create("http://localhost:" + serverB.getAddress().getPort() + "/b.git");

                    Path configFile = tempDir.resolve("repos.json");
                    Files.writeString(configFile,
                            """
                            {
                              "credentials": {
                                "profile_a": { "username": "alice", "password": "secret-a" },
                                "profile_b": { "username": "bob", "password": "secret-b" }
                              },
                              "repositories": {
                                "repo_a": { "url": "%s", "credentials": "profile_a" },
                                "repo_b": { "url": "%s", "credentials": "profile_b" },
                                "repo_b_wrong": { "url": "%s", "credentials": "profile_a" }
                              }
                            }
                            """.formatted(urlA, urlB, urlB));

                    try (AutoCloseableManager manager = new AutoCloseableManager(new GitConfig()
                            .setRepositoriesFile(configFile.toFile())
                            .setAllowedSchemes(Set.of("http"))
                            .setCacheDirectory(tempDir.resolve("cache").toFile()))) {
                        assertThat(countCommits(manager.get().getRepository("repo_a", Snapshot.latest(0)).getRepository())).isEqualTo(2);
                        assertThat(countCommits(manager.get().getRepository("repo_b", Snapshot.latest(0)).getRepository())).isEqualTo(1);
                        // repo_b_wrong uses profile_a and must fail authentication rather than leaking profile_b
                        assertTrinoExceptionThrownBy(() -> manager.get().getRepository("repo_b_wrong", Snapshot.latest(0)))
                                .hasErrorCode(GIT_AUTHENTICATION_ERROR);
                    }
                }
                finally {
                    serverB.stop(0);
                }
            }
            finally {
                serverA.stop(0);
            }
        }
    }

    private static SshServer startGitSshServer(Repository repository, KeyPair hostKey, List<PublicKey> allowedClientKeys)
            throws IOException
    {
        SshServer server = SshServer.setUpDefaultServer();
        server.setHost("127.0.0.1");
        server.setPort(0);
        server.setKeyPairProvider(KeyPairProvider.wrap(hostKey));
        server.setPublickeyAuthenticator((_, key, _) ->
                allowedClientKeys.stream().anyMatch(allowed -> KeyUtils.compareKeys(allowed, key)));
        server.setCommandFactory((_, command) -> new UploadPackSshCommand(command, repository));
        server.start();
        return server;
    }

    private static final class UploadPackSshCommand
            extends AbstractCommandSupport
    {
        private final Repository repository;

        private UploadPackSshCommand(String command, Repository repository)
        {
            super(command, null);
            this.repository = repository;
        }

        @Override
        public void run()
        {
            try (UploadPack uploadPack = new UploadPack(repository)) {
                uploadPack.upload(getInputStream(), getOutputStream(), getErrorStream());
                onExit(0);
            }
            catch (IOException e) {
                onExit(1, e.getMessage());
            }
        }
    }

    private static final class AuthenticatingConnectProxy
            implements AutoCloseable
    {
        private final ServerSocket serverSocket;
        private final ExecutorService executor = Executors.newCachedThreadPool();
        private final String expectedProxyAuth;
        private final AtomicInteger connectAttempts = new AtomicInteger();

        private AuthenticatingConnectProxy(String expectedProxyAuth)
                throws IOException
        {
            this.expectedProxyAuth = expectedProxyAuth;
            this.serverSocket = new ServerSocket(0, 16, InetAddress.getLoopbackAddress());
            executor.execute(this::acceptLoop);
        }

        private int port()
        {
            return serverSocket.getLocalPort();
        }

        private int connectAttempts()
        {
            return connectAttempts.get();
        }

        private void acceptLoop()
        {
            while (!serverSocket.isClosed()) {
                try {
                    Socket client = serverSocket.accept();
                    executor.execute(() -> handleClient(client));
                }
                catch (IOException _) {
                    return;
                }
            }
        }

        private void handleClient(Socket client)
        {
            try (client) {
                InputStream in = client.getInputStream();
                OutputStream out = client.getOutputStream();
                String requestLine = readLine(in);
                if (requestLine == null || !requestLine.startsWith("CONNECT ")) {
                    out.write("HTTP/1.1 405 Method Not Allowed\r\n\r\n".getBytes(ISO_8859_1));
                    out.flush();
                    return;
                }
                connectAttempts.incrementAndGet();
                String target = Splitter.on(' ').splitToList(requestLine).get(1);
                String proxyAuth = null;
                String line;
                while ((line = readLine(in)) != null && !line.isEmpty()) {
                    int colon = line.indexOf(':');
                    if (colon > 0 && "Proxy-Authorization".equalsIgnoreCase(line.substring(0, colon).trim())) {
                        proxyAuth = line.substring(colon + 1).trim();
                    }
                }
                if (!expectedProxyAuth.equals(proxyAuth)) {
                    out.write("HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic realm=\"proxy\"\r\n\r\n".getBytes(ISO_8859_1));
                    out.flush();
                    return;
                }
                int lastColon = target.lastIndexOf(':');
                String targetHost = target.substring(0, lastColon);
                int targetPort = Integer.parseInt(target.substring(lastColon + 1));
                try (Socket upstream = new Socket(targetHost, targetPort)) {
                    out.write("HTTP/1.1 200 Connection Established\r\n\r\n".getBytes(ISO_8859_1));
                    out.flush();
                    OutputStream upstreamOut = upstream.getOutputStream();
                    InputStream upstreamIn = upstream.getInputStream();
                    var clientToUpstream = executor.submit(() -> copyQuietly(in, upstreamOut));
                    copyQuietly(upstreamIn, out);
                    clientToUpstream.get();
                }
            }
            catch (Exception _) {
                // connection closed
            }
        }

        private static String readLine(InputStream in)
                throws IOException
        {
            StringBuilder sb = new StringBuilder();
            int b;
            while ((b = in.read()) != -1) {
                if (b == '\n') {
                    break;
                }
                if (b != '\r') {
                    sb.append((char) b);
                }
            }
            return b == -1 && sb.isEmpty() ? null : sb.toString();
        }

        private static void copyQuietly(InputStream in, OutputStream out)
        {
            try {
                in.transferTo(out);
                out.flush();
            }
            catch (IOException _) {
                // expected on tunnel close
            }
        }

        @Override
        public void close()
                throws IOException
        {
            serverSocket.close();
            executor.shutdownNow();
        }
    }

    private static void handleSmartHttpGit(HttpExchange exchange, Repository repository, Optional<String> expectedAuth)
            throws IOException
    {
        if (expectedAuth.isPresent()) {
            String header = exchange.getRequestHeaders().getFirst("Authorization");
            if (!expectedAuth.orElseThrow().equals(header)) {
                exchange.getResponseHeaders().add("WWW-Authenticate", "Basic realm=\"git\"");
                exchange.sendResponseHeaders(401, -1);
                exchange.close();
                return;
            }
        }
        String path = exchange.getRequestURI().getPath();
        String query = exchange.getRequestURI().getQuery();
        String gitProtocol = exchange.getRequestHeaders().getFirst("Git-Protocol");
        try {
            if (path.endsWith("/info/refs") && "service=git-upload-pack".equals(query)) {
                ByteArrayOutputStream body = new ByteArrayOutputStream();
                PacketLineOut pkt = new PacketLineOut(body);
                pkt.writeString("# service=git-upload-pack\n");
                pkt.end();
                try (UploadPack uploadPack = new UploadPack(repository)) {
                    uploadPack.setBiDirectionalPipe(false);
                    if (gitProtocol != null && !gitProtocol.isEmpty()) {
                        uploadPack.setExtraParameters(List.of(gitProtocol));
                    }
                    uploadPack.sendAdvertisedRefs(new RefAdvertiser.PacketLineOutRefAdvertiser(pkt));
                }
                byte[] responseBytes = body.toByteArray();
                exchange.getResponseHeaders().set("Content-Type", "application/x-git-upload-pack-advertisement");
                exchange.sendResponseHeaders(200, responseBytes.length);
                exchange.getResponseBody().write(responseBytes);
                exchange.close();
                return;
            }
            if (path.endsWith("/git-upload-pack") && "POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                byte[] rawRequest = exchange.getRequestBody().readAllBytes();
                byte[] requestBytes = "gzip".equalsIgnoreCase(exchange.getRequestHeaders().getFirst("Content-Encoding"))
                        ? new GZIPInputStream(new ByteArrayInputStream(rawRequest)).readAllBytes()
                        : rawRequest;
                ByteArrayOutputStream out = new ByteArrayOutputStream();
                try (UploadPack uploadPack = new UploadPack(repository)) {
                    uploadPack.setBiDirectionalPipe(false);
                    if (gitProtocol != null && !gitProtocol.isEmpty()) {
                        uploadPack.setExtraParameters(List.of(gitProtocol));
                    }
                    uploadPack.upload(new ByteArrayInputStream(requestBytes), out, new ByteArrayOutputStream());
                }
                byte[] responseBytes = out.toByteArray();
                exchange.getResponseHeaders().set("Content-Type", "application/x-git-upload-pack-result");
                exchange.sendResponseHeaders(200, responseBytes.length);
                exchange.getResponseBody().write(responseBytes);
                exchange.close();
                return;
            }
            exchange.sendResponseHeaders(404, -1);
            exchange.close();
        }
        catch (Throwable t) {
            byte[] message = (t.getClass().getName() + ": " + t.getMessage()).getBytes(UTF_8);
            exchange.sendResponseHeaders(500, message.length);
            exchange.getResponseBody().write(message);
            exchange.close();
        }
    }

    private static void forwardHttpRequest(HttpExchange exchange, int backendPort)
            throws IOException
    {
        URI requestUri = exchange.getRequestURI();
        String pathAndQuery = requestUri.getRawPath() + (requestUri.getRawQuery() == null ? "" : "?" + requestUri.getRawQuery());
        URI target = URI.create("http://127.0.0.1:" + backendPort + pathAndQuery);
        HttpURLConnection conn = (HttpURLConnection) target.toURL().openConnection();
        try {
            conn.setRequestMethod(exchange.getRequestMethod());
            for (String header : List.of("Content-Type", "Content-Encoding", "Git-Protocol", "Authorization")) {
                String value = exchange.getRequestHeaders().getFirst(header);
                if (value != null) {
                    conn.setRequestProperty(header, value);
                }
            }
            if ("POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                conn.setDoOutput(true);
                byte[] body = exchange.getRequestBody().readAllBytes();
                try (OutputStream out = conn.getOutputStream()) {
                    out.write(body);
                }
            }
            int status = conn.getResponseCode();
            byte[] response;
            try (InputStream stream = status >= 400 ? conn.getErrorStream() : conn.getInputStream()) {
                response = stream == null ? new byte[0] : stream.readAllBytes();
            }
            String respContentType = conn.getContentType();
            if (respContentType != null) {
                exchange.getResponseHeaders().set("Content-Type", respContentType);
            }
            exchange.sendResponseHeaders(status, response.length);
            if (response.length > 0) {
                exchange.getResponseBody().write(response);
            }
            exchange.close();
        }
        finally {
            conn.disconnect();
        }
    }

    private static void generateSshKey(Path keyPath, String passphrase)
            throws Exception
    {
        Process process = new ProcessBuilder(
                "ssh-keygen",
                "-t",
                "ed25519",
                "-N",
                passphrase,
                "-f",
                keyPath.toString(),
                "-q")
                .redirectErrorStream(true)
                .start();
        String output = new String(process.getInputStream().readAllBytes(), UTF_8);
        assertThat(process.waitFor()).withFailMessage("ssh-keygen failed: %s", output).isEqualTo(0);
    }

    private static PublicKey loadPublicKey(Path keyPath, String passphrase)
            throws Exception
    {
        try (InputStream input = Files.newInputStream(keyPath)) {
            Iterable<KeyPair> pairs = SecurityUtils.loadKeyPairIdentities(
                    null,
                    NamedResource.ofName(keyPath.getFileName().toString()),
                    input,
                    passphrase.isEmpty()
                            ? FilePasswordProvider.EMPTY
                            : FilePasswordProvider.of(passphrase));
            return pairs.iterator().next().getPublic();
        }
    }

    private static String formatKnownHostLine(String host, int port, PublicKey key)
            throws IOException
    {
        StringBuilder sb = new StringBuilder();
        sb.append('[').append(host).append("]:").append(port).append(' ');
        PublicKeyEntry.appendPublicKeyEntry(sb, key);
        sb.append('\n');
        return sb.toString();
    }

    private static String formatHashedKnownHostLine(String hostPattern, PublicKey key)
            throws Exception
    {
        byte[] salt = new byte[] {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20};
        Mac mac = Mac.getInstance("HmacSHA1");
        mac.init(new SecretKeySpec(salt, "HmacSHA1"));
        byte[] hash = mac.doFinal(hostPattern.getBytes(UTF_8));
        StringBuilder sb = new StringBuilder();
        sb.append("|1|")
                .append(Base64.getEncoder().encodeToString(salt))
                .append('|')
                .append(Base64.getEncoder().encodeToString(hash))
                .append(' ');
        PublicKeyEntry.appendPublicKeyEntry(sb, key);
        sb.append('\n');
        return sb.toString();
    }

    private static void generateSelfSignedKeystoreAndTruststore(Path keystore, Path cert, Path truststore, String password)
            throws Exception
    {
        String keytool = Path.of(System.getProperty("java.home"), "bin", "keytool").toString();
        runProcess(
                keytool,
                "-genkeypair",
                "-alias",
                "server",
                "-keyalg",
                "RSA",
                "-keysize",
                "2048",
                "-storetype",
                "PKCS12",
                "-keystore",
                keystore.toString(),
                "-storepass",
                password,
                "-keypass",
                password,
                "-dname",
                "CN=localhost",
                "-ext",
                "SAN=DNS:localhost,IP:127.0.0.1",
                "-validity",
                "1");
        runProcess(
                keytool,
                "-exportcert",
                "-alias",
                "server",
                "-keystore",
                keystore.toString(),
                "-storepass",
                password,
                "-file",
                cert.toString(),
                "-rfc");
        runProcess(
                keytool,
                "-importcert",
                "-noprompt",
                "-alias",
                "server",
                "-file",
                cert.toString(),
                "-storetype",
                "PKCS12",
                "-keystore",
                truststore.toString(),
                "-storepass",
                password);
    }

    private static void runProcess(String... command)
            throws Exception
    {
        Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
        String output = new String(process.getInputStream().readAllBytes(), UTF_8);
        assertThat(process.waitFor()).withFailMessage("Command failed (%s): %s", List.of(command), output).isEqualTo(0);
    }

    private static long countCommits(Repository repository)
            throws IOException
    {
        try (RevWalk revWalk = new RevWalk(repository)) {
            long count = 0;
            var commits = CommitWalks.walkCommits(revWalk, repository.getRefDatabase().getRefs(), Optional.empty());
            while (commits.hasNext()) {
                commits.next();
                count++;
            }
            return count;
        }
    }

    private static final class AutoCloseableManager
            implements AutoCloseable
    {
        private final GitRepositoryManager manager;

        private AutoCloseableManager(GitConfig config)
        {
            this.manager = new GitRepositoryManager(config);
        }

        private GitRepositoryManager get()
        {
            return manager;
        }

        @Override
        public void close()
        {
            manager.close();
        }
    }
}
