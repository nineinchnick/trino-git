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

import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;

import java.nio.file.Path;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;

import static com.google.common.base.Preconditions.checkArgument;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;

public final class RepositoryCredentials
{
    public static final RepositoryCredentials EMPTY = builder().build();

    private final Optional<String> username;
    private final Optional<String> password;
    private final Optional<Path> sshPrivateKeyPath;
    private final Optional<String> sshPrivateKey;
    private final Optional<String> sshPassphrase;
    private final Optional<Path> sshKnownHostsPath;
    private final boolean sshStrictHostKeyChecking;
    private final boolean httpSslVerify;
    private final Optional<Path> httpSslTruststorePath;
    private final Optional<String> httpSslTruststorePassword;
    private final Optional<String> httpProxyHost;
    private final OptionalInt httpProxyPort;
    private final Optional<String> httpProxyUsername;
    private final Optional<String> httpProxyPassword;

    private RepositoryCredentials(Builder builder)
    {
        this.username = builder.username;
        this.password = builder.password;
        this.sshPrivateKeyPath = builder.sshPrivateKeyPath;
        this.sshPrivateKey = builder.sshPrivateKey;
        this.sshPassphrase = builder.sshPassphrase;
        this.sshKnownHostsPath = builder.sshKnownHostsPath;
        this.sshStrictHostKeyChecking = builder.sshStrictHostKeyChecking;
        this.httpSslVerify = builder.httpSslVerify;
        this.httpSslTruststorePath = builder.httpSslTruststorePath;
        this.httpSslTruststorePassword = builder.httpSslTruststorePassword;
        this.httpProxyHost = builder.httpProxyHost;
        this.httpProxyPort = builder.httpProxyPort;
        this.httpProxyUsername = builder.httpProxyUsername;
        this.httpProxyPassword = builder.httpProxyPassword;

        checkArgument(password.isEmpty() || (username.isPresent() && !username.orElseThrow().isEmpty()),
                "username must be set when password is set");
        checkArgument(sshPrivateKeyPath.isEmpty() || sshPrivateKey.isEmpty(),
                "Cannot specify both sshPrivateKeyPath and sshPrivateKey");
        checkArgument(httpProxyHost.isEmpty() == httpProxyPort.isEmpty(),
                "httpProxyHost and httpProxyPort must both be set or both omitted");
        if (httpProxyPort.isPresent()) {
            int port = httpProxyPort.orElseThrow();
            checkArgument(port >= 1 && port <= 65535, "httpProxyPort must be between 1 and 65535: %s", port);
        }
        checkArgument(httpProxyPassword.isEmpty() || (httpProxyUsername.isPresent() && !httpProxyUsername.orElseThrow().isEmpty()),
                "httpProxyUsername must be set when httpProxyPassword is set");
        checkArgument(httpProxyUsername.isEmpty() || httpProxyHost.isPresent(),
                "httpProxyHost must be set when httpProxyUsername is set");
        checkArgument(httpSslTruststorePassword.isEmpty() || httpSslTruststorePath.isPresent(),
                "httpSslTruststorePath must be set when httpSslTruststorePassword is set");
    }

    public static Builder builder()
    {
        return new Builder();
    }

    public Optional<String> username()
    {
        return username;
    }

    public Optional<String> password()
    {
        return password;
    }

    public Optional<Path> sshPrivateKeyPath()
    {
        return sshPrivateKeyPath;
    }

    public Optional<String> sshPrivateKey()
    {
        return sshPrivateKey;
    }

    public Optional<String> sshPassphrase()
    {
        return sshPassphrase;
    }

    public Optional<Path> sshKnownHostsPath()
    {
        return sshKnownHostsPath;
    }

    public boolean sshStrictHostKeyChecking()
    {
        return sshStrictHostKeyChecking;
    }

    public boolean httpSslVerify()
    {
        return httpSslVerify;
    }

    public Optional<Path> httpSslTruststorePath()
    {
        return httpSslTruststorePath;
    }

    public Optional<String> httpSslTruststorePassword()
    {
        return httpSslTruststorePassword;
    }

    public Optional<String> httpProxyHost()
    {
        return httpProxyHost;
    }

    public OptionalInt httpProxyPort()
    {
        return httpProxyPort;
    }

    public Optional<String> httpProxyUsername()
    {
        return httpProxyUsername;
    }

    public Optional<String> httpProxyPassword()
    {
        return httpProxyPassword;
    }

    public boolean hasHttpTransportCustomization()
    {
        return !httpSslVerify || httpSslTruststorePath.isPresent() || httpProxyHost.isPresent();
    }

    public String identityFingerprint()
    {
        Hasher hasher = Hashing.sha256().newHasher();
        hashOptional(hasher, "u", username);
        hashOptional(hasher, "p", password);
        hashOptional(hasher, "skp", sshPrivateKeyPath.map(path -> path.toAbsolutePath().normalize().toString()));
        hashOptional(hasher, "sk", sshPrivateKey);
        hashOptional(hasher, "sp", sshPassphrase);
        hashOptional(hasher, "kh", sshKnownHostsPath.map(path -> path.toAbsolutePath().normalize().toString()));
        hasher.putBoolean(sshStrictHostKeyChecking);
        hasher.putBoolean(httpSslVerify);
        hashOptional(hasher, "ts", httpSslTruststorePath.map(path -> path.toAbsolutePath().normalize().toString()));
        hashOptional(hasher, "tsp", httpSslTruststorePassword);
        hashOptional(hasher, "ph", httpProxyHost);
        hasher.putInt(httpProxyPort.orElse(-1));
        hashOptional(hasher, "pu", httpProxyUsername);
        hashOptional(hasher, "pp", httpProxyPassword);
        return hasher.hash().toString();
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) {
            return true;
        }
        if (!(o instanceof RepositoryCredentials that)) {
            return false;
        }
        return sshStrictHostKeyChecking == that.sshStrictHostKeyChecking
                && httpSslVerify == that.httpSslVerify
                && username.equals(that.username)
                && password.equals(that.password)
                && sshPrivateKeyPath.equals(that.sshPrivateKeyPath)
                && sshPrivateKey.equals(that.sshPrivateKey)
                && sshPassphrase.equals(that.sshPassphrase)
                && sshKnownHostsPath.equals(that.sshKnownHostsPath)
                && httpSslTruststorePath.equals(that.httpSslTruststorePath)
                && httpSslTruststorePassword.equals(that.httpSslTruststorePassword)
                && httpProxyHost.equals(that.httpProxyHost)
                && httpProxyPort.equals(that.httpProxyPort)
                && httpProxyUsername.equals(that.httpProxyUsername)
                && httpProxyPassword.equals(that.httpProxyPassword);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(
                username,
                password,
                sshPrivateKeyPath,
                sshPrivateKey,
                sshPassphrase,
                sshKnownHostsPath,
                sshStrictHostKeyChecking,
                httpSslVerify,
                httpSslTruststorePath,
                httpSslTruststorePassword,
                httpProxyHost,
                httpProxyPort,
                httpProxyUsername,
                httpProxyPassword);
    }

    @Override
    public String toString()
    {
        return "RepositoryCredentials{"
                + "username=" + username
                + ", hasPassword=" + password.isPresent()
                + ", sshPrivateKeyPath=" + sshPrivateKeyPath
                + ", hasInlineSshKey=" + sshPrivateKey.isPresent()
                + ", hasSshPassphrase=" + sshPassphrase.isPresent()
                + ", sshKnownHostsPath=" + sshKnownHostsPath
                + ", sshStrictHostKeyChecking=" + sshStrictHostKeyChecking
                + ", httpSslVerify=" + httpSslVerify
                + ", httpSslTruststorePath=" + httpSslTruststorePath
                + ", httpProxyHost=" + httpProxyHost
                + ", httpProxyPort=" + httpProxyPort
                + '}';
    }

    private static void hashOptional(Hasher hasher, String tag, Optional<String> value)
    {
        hasher.putString(tag, UTF_8);
        hasher.putBoolean(value.isPresent());
        value.ifPresent(s -> {
            hasher.putInt(s.length());
            hasher.putString(s, UTF_8);
        });
    }

    public static final class Builder
    {
        private Optional<String> username = Optional.empty();
        private Optional<String> password = Optional.empty();
        private Optional<Path> sshPrivateKeyPath = Optional.empty();
        private Optional<String> sshPrivateKey = Optional.empty();
        private Optional<String> sshPassphrase = Optional.empty();
        private Optional<Path> sshKnownHostsPath = Optional.empty();
        private boolean sshStrictHostKeyChecking = true;
        private boolean httpSslVerify = true;
        private Optional<Path> httpSslTruststorePath = Optional.empty();
        private Optional<String> httpSslTruststorePassword = Optional.empty();
        private Optional<String> httpProxyHost = Optional.empty();
        private OptionalInt httpProxyPort = OptionalInt.empty();
        private Optional<String> httpProxyUsername = Optional.empty();
        private Optional<String> httpProxyPassword = Optional.empty();

        private Builder() {}

        public Builder setUsername(Optional<String> username)
        {
            this.username = requireNonNull(username, "username is null");
            return this;
        }

        public Builder setPassword(Optional<String> password)
        {
            this.password = requireNonNull(password, "password is null");
            return this;
        }

        public Builder setSshPrivateKeyPath(Optional<Path> sshPrivateKeyPath)
        {
            this.sshPrivateKeyPath = requireNonNull(sshPrivateKeyPath, "sshPrivateKeyPath is null");
            return this;
        }

        public Builder setSshPrivateKey(Optional<String> sshPrivateKey)
        {
            this.sshPrivateKey = requireNonNull(sshPrivateKey, "sshPrivateKey is null");
            return this;
        }

        public Builder setSshPassphrase(Optional<String> sshPassphrase)
        {
            this.sshPassphrase = requireNonNull(sshPassphrase, "sshPassphrase is null");
            return this;
        }

        public Builder setSshKnownHostsPath(Optional<Path> sshKnownHostsPath)
        {
            this.sshKnownHostsPath = requireNonNull(sshKnownHostsPath, "sshKnownHostsPath is null");
            return this;
        }

        public Builder setSshStrictHostKeyChecking(boolean sshStrictHostKeyChecking)
        {
            this.sshStrictHostKeyChecking = sshStrictHostKeyChecking;
            return this;
        }

        public Builder setHttpSslVerify(boolean httpSslVerify)
        {
            this.httpSslVerify = httpSslVerify;
            return this;
        }

        public Builder setHttpSslTruststorePath(Optional<Path> httpSslTruststorePath)
        {
            this.httpSslTruststorePath = requireNonNull(httpSslTruststorePath, "httpSslTruststorePath is null");
            return this;
        }

        public Builder setHttpSslTruststorePassword(Optional<String> httpSslTruststorePassword)
        {
            this.httpSslTruststorePassword = requireNonNull(httpSslTruststorePassword, "httpSslTruststorePassword is null");
            return this;
        }

        public Builder setHttpProxyHost(Optional<String> httpProxyHost)
        {
            this.httpProxyHost = requireNonNull(httpProxyHost, "httpProxyHost is null");
            return this;
        }

        public Builder setHttpProxyPort(OptionalInt httpProxyPort)
        {
            this.httpProxyPort = requireNonNull(httpProxyPort, "httpProxyPort is null");
            return this;
        }

        public Builder setHttpProxyUsername(Optional<String> httpProxyUsername)
        {
            this.httpProxyUsername = requireNonNull(httpProxyUsername, "httpProxyUsername is null");
            return this;
        }

        public Builder setHttpProxyPassword(Optional<String> httpProxyPassword)
        {
            this.httpProxyPassword = requireNonNull(httpProxyPassword, "httpProxyPassword is null");
            return this;
        }

        public RepositoryCredentials build()
        {
            return new RepositoryCredentials(this);
        }
    }
}
