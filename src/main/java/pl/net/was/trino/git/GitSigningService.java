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

import com.google.inject.Inject;
import io.trino.spi.TrinoException;
import org.eclipse.jgit.lib.Config;
import org.eclipse.jgit.lib.GpgConfig;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.lib.SignatureVerifier;
import org.eclipse.jgit.lib.SignatureVerifier.SignatureVerification;
import org.eclipse.jgit.lib.Signer;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevObject;
import org.eclipse.jgit.revwalk.RevTag;
import org.eclipse.jgit.revwalk.RevWalk;
import org.eclipse.jgit.signing.ssh.SshSignatureVerifierFactory;
import org.eclipse.jgit.signing.ssh.SshSignerFactory;
import org.eclipse.jgit.transport.CredentialItem;
import org.eclipse.jgit.transport.CredentialsProvider;
import org.eclipse.jgit.transport.URIish;
import org.eclipse.jgit.util.RawParseUtils;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static pl.net.was.trino.git.GitErrorCode.GIT_READ_ERROR;

/**
 * Provides optional SSH commit/tag signing and cryptographic signature verification using JGit's built-in
 * Apache SSHD signer and verifier without mutating global JVM signer registries.
 */
public final class GitSigningService
{
    public enum SigningFormat
    {
        NONE,
        SSH;

        public static SigningFormat fromConfigValue(String value)
        {
            requireNonNull(value, "signingFormat is null");
            return switch (value.strip().toLowerCase(ENGLISH)) {
                case "none" -> NONE;
                case "ssh" -> SSH;
                default -> throw new IllegalArgumentException("Unsupported git.signing-format: " + value + " (expected none or ssh)");
            };
        }
    }

    public static final class VerificationSummary
    {
        private final boolean verified;
        private final String status;
        private final Optional<String> format;
        private final Optional<String> signer;
        private final Optional<String> keyFingerprint;
        private final Optional<String> message;

        private VerificationSummary(
                boolean verified,
                String status,
                Optional<String> format,
                Optional<String> signer,
                Optional<String> keyFingerprint,
                Optional<String> message)
        {
            this.verified = verified;
            this.status = requireNonNull(status, "status is null");
            this.format = requireNonNull(format, "format is null");
            this.signer = requireNonNull(signer, "signer is null");
            this.keyFingerprint = requireNonNull(keyFingerprint, "keyFingerprint is null");
            this.message = requireNonNull(message, "message is null");
        }

        public static Builder builder(boolean verified, String status)
        {
            return new Builder(verified, status);
        }

        public boolean verified()
        {
            return verified;
        }

        public String status()
        {
            return status;
        }

        public Optional<String> format()
        {
            return format;
        }

        public Optional<String> signer()
        {
            return signer;
        }

        public Optional<String> keyFingerprint()
        {
            return keyFingerprint;
        }

        public Optional<String> message()
        {
            return message;
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o) {
                return true;
            }
            if (!(o instanceof VerificationSummary other)) {
                return false;
            }
            return verified == other.verified
                    && status.equals(other.status)
                    && format.equals(other.format)
                    && signer.equals(other.signer)
                    && keyFingerprint.equals(other.keyFingerprint)
                    && message.equals(other.message);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(verified, status, format, signer, keyFingerprint, message);
        }

        @Override
        public String toString()
        {
            return "VerificationSummary[verified=%s, status=%s, format=%s, signer=%s, keyFingerprint=%s, message=%s]"
                    .formatted(verified, status, format, signer, keyFingerprint, message);
        }

        public static final class Builder
        {
            private final boolean verified;
            private final String status;
            private Optional<String> format = Optional.empty();
            private Optional<String> signer = Optional.empty();
            private Optional<String> keyFingerprint = Optional.empty();
            private Optional<String> message = Optional.empty();

            private Builder(boolean verified, String status)
            {
                this.verified = verified;
                this.status = requireNonNull(status, "status is null");
            }

            public Builder setFormat(Optional<String> format)
            {
                this.format = requireNonNull(format, "format is null");
                return this;
            }

            public Builder setSigner(Optional<String> signer)
            {
                this.signer = requireNonNull(signer, "signer is null");
                return this;
            }

            public Builder setKeyFingerprint(Optional<String> keyFingerprint)
            {
                this.keyFingerprint = requireNonNull(keyFingerprint, "keyFingerprint is null");
                return this;
            }

            public Builder setMessage(Optional<String> message)
            {
                this.message = requireNonNull(message, "message is null");
                return this;
            }

            public VerificationSummary build()
            {
                return new VerificationSummary(verified, status, format, signer, keyFingerprint, message);
            }
        }
    }

    private static final byte[] GPGSIG_HEADER = "gpgsig".getBytes(UTF_8);
    private static final GitSigningService DISABLED = new GitSigningService(
            SigningFormat.NONE,
            Optional.empty(),
            Optional.empty(),
            false,
            false,
            Optional.empty(),
            Optional.empty());

    private final SigningFormat format;
    private final Optional<Path> signingKeyPath;
    private final Optional<String> signingKeyPassphrase;
    private final boolean signCommits;
    private final boolean signTags;
    private final Optional<Path> allowedSignersFile;
    private final Optional<Path> revokedSignersFile;
    private final Optional<Signer> sshSigner;
    private final SignatureVerifier sshVerifier;

    @Inject
    public GitSigningService(GitConfig config)
    {
        this(config.getSigningFormat(),
                Optional.ofNullable(config.getSigningKeyPath()).map(File::toPath),
                Optional.ofNullable(config.getSigningKeyPassphrase()).filter(value -> !value.isEmpty()),
                config.isSignCommits(),
                config.isSignTags(),
                Optional.ofNullable(config.getAllowedSignersFile()).map(File::toPath),
                Optional.ofNullable(config.getRevokedSignersFile()).map(File::toPath));
    }

    private GitSigningService(
            SigningFormat format,
            Optional<Path> signingKeyPath,
            Optional<String> signingKeyPassphrase,
            boolean signCommits,
            boolean signTags,
            Optional<Path> allowedSignersFile,
            Optional<Path> revokedSignersFile)
    {
        this.format = requireNonNull(format, "format is null");
        this.signingKeyPath = requireNonNull(signingKeyPath, "signingKeyPath is null");
        this.signingKeyPassphrase = requireNonNull(signingKeyPassphrase, "signingKeyPassphrase is null");
        this.signCommits = signCommits;
        this.signTags = signTags;
        this.allowedSignersFile = requireNonNull(allowedSignersFile, "allowedSignersFile is null");
        this.revokedSignersFile = requireNonNull(revokedSignersFile, "revokedSignersFile is null");
        this.sshSigner = format == SigningFormat.SSH && signingKeyPath.isPresent()
                ? Optional.of(new SshSignerFactory().create())
                : Optional.empty();
        this.sshVerifier = new SshSignatureVerifierFactory().create();
    }

    public static GitSigningService disabled()
    {
        return DISABLED;
    }

    public Optional<Signer> getCommitSigner()
    {
        return signCommits ? sshSigner : Optional.empty();
    }

    public Optional<Signer> getTagSigner()
    {
        return signTags ? sshSigner : Optional.empty();
    }

    public GpgConfig createSigningGpgConfig(Repository repository)
    {
        Config config = new Config(repository.getConfig());
        if (format == SigningFormat.SSH) {
            config.setString("gpg", null, "format", "ssh");
            signingKeyPath.ifPresent(path -> config.setString("user", null, "signingKey", path.toAbsolutePath().normalize().toString()));
            config.setBoolean("commit", null, "gpgSign", signCommits);
            config.setBoolean("tag", null, "gpgSign", signTags);
        }
        return new GpgConfig(config);
    }

    public CredentialsProvider createSigningCredentialsProvider()
    {
        if (signingKeyPassphrase.isEmpty()) {
            return null;
        }
        String passphrase = signingKeyPassphrase.orElseThrow();
        return new PassphraseCredentialsProvider(passphrase);
    }

    public VerificationSummary verifyObject(Repository repository, ObjectId objectId)
    {
        requireNonNull(repository, "repository is null");
        requireNonNull(objectId, "objectId is null");
        try (RevWalk walk = new RevWalk(repository)) {
            RevObject object = walk.parseAny(objectId);
            byte[] rawSignature;
            byte[] payload;
            if (object instanceof RevCommit commit) {
                walk.parseBody(commit);
                rawSignature = commit.getRawGpgSignature();
                if (!GitSignatures.isSigned(rawSignature)) {
                    return VerificationSummary.builder(false, "unsigned").build();
                }
                payload = extractCommitSignedPayload(commit.getRawBuffer());
            }
            else if (object instanceof RevTag tag) {
                walk.parseBody(tag);
                rawSignature = tag.getRawGpgSignature();
                if (!GitSignatures.isSigned(rawSignature)) {
                    return VerificationSummary.builder(false, "unsigned").build();
                }
                byte[] rawBuffer = tag.getRawBuffer();
                if (rawBuffer.length < rawSignature.length) {
                    return VerificationSummary.builder(false, "bad")
                            .setFormat(GitSignatures.signatureType(rawSignature))
                            .setMessage(Optional.of("Malformed signed tag payload"))
                            .build();
                }
                payload = Arrays.copyOfRange(rawBuffer, 0, rawBuffer.length - rawSignature.length);
            }
            else {
                return VerificationSummary.builder(false, "unsupported_object")
                        .setMessage(Optional.of("Only commits and annotated tags can be verified"))
                        .build();
            }

            Optional<String> sigType = GitSignatures.signatureType(rawSignature);
            if (!Optional.of("ssh").equals(sigType)) {
                return VerificationSummary.builder(false, "unsupported_format")
                        .setFormat(sigType)
                        .setMessage(Optional.of("Only SSH signatures are supported by the built-in verifier"))
                        .build();
            }
            if (allowedSignersFile.isEmpty()) {
                return VerificationSummary.builder(false, "unconfigured")
                        .setFormat(sigType)
                        .setMessage(Optional.of("Configure git.allowed-signers-file to verify SSH signatures"))
                        .build();
            }
            requireReadablePolicyFile(allowedSignersFile.orElseThrow(), "git.allowed-signers-file");
            if (revokedSignersFile.isPresent()) {
                // JGit's OpenSshKrl silently installs an empty revocation state on NoSuchFileException; fail closed instead
                requireReadablePolicyFile(revokedSignersFile.orElseThrow(), "git.revoked-signers-file");
            }
            if (payload == null) {
                return VerificationSummary.builder(false, "bad")
                        .setFormat(sigType)
                        .setMessage(Optional.of("Missing signature header"))
                        .build();
            }

            GpgConfig verifyConfig = createVerifyGpgConfig(repository);
            SignatureVerification verification;
            try {
                verification = sshVerifier.verify(repository, verifyConfig, payload, rawSignature);
            }
            catch (IOException e) {
                throw e;
            }
            catch (TrinoException e) {
                throw e;
            }
            catch (RuntimeException e) {
                // JGit/SSHD buffer parsing can throw unchecked exceptions on malformed SSH signature blobs
                return VerificationSummary.builder(false, "bad")
                        .setFormat(sigType)
                        .setMessage(Optional.of("Malformed SSH signature (" + e.getClass().getSimpleName() + ")"))
                        .build();
            }
            if (verification == null) {
                return VerificationSummary.builder(false, "bad")
                        .setFormat(sigType)
                        .setMessage(Optional.of("Signature verification returned no result"))
                        .build();
            }
            String status;
            if (verification.verified()) {
                status = "good";
            }
            else if (verification.expired()) {
                status = "expired";
            }
            else {
                status = "bad";
            }
            return VerificationSummary.builder(verification.verified(), status)
                    .setFormat(sigType)
                    .setSigner(Optional.ofNullable(verification.signer()).filter(s -> !s.isEmpty()))
                    .setKeyFingerprint(Optional.ofNullable(verification.keyFingerprint()).filter(s -> !s.isEmpty()))
                    .setMessage(Optional.ofNullable(verification.message()).filter(s -> !s.isEmpty()))
                    .build();
        }
        catch (IOException e) {
            throw new TrinoException(GIT_READ_ERROR, "Failed to verify signature for object " + objectId.getName(), e);
        }
    }

    private static void requireReadablePolicyFile(Path file, String propertyName)
    {
        if (!Files.isRegularFile(file) || !Files.isReadable(file)) {
            throw new TrinoException(
                    GIT_READ_ERROR,
                    "Configured %s is missing or unreadable; refusing to verify signature".formatted(propertyName));
        }
    }

    private GpgConfig createVerifyGpgConfig(Repository repository)
    {
        Config config = new Config(repository.getConfig());
        config.setString("gpg", null, "format", "ssh");
        allowedSignersFile.ifPresent(path ->
                config.setString("gpg", "ssh", "allowedSignersFile", path.toAbsolutePath().normalize().toString()));
        revokedSignersFile.ifPresent(path ->
                config.setString("gpg", "ssh", "revocationFile", path.toAbsolutePath().normalize().toString()));
        return new GpgConfig(config);
    }

    private static byte[] extractCommitSignedPayload(byte[] rawBuffer)
    {
        int headerStart = RawParseUtils.headerStart(GPGSIG_HEADER, rawBuffer, 0);
        if (headerStart < 0) {
            return null;
        }
        int end = RawParseUtils.nextLfSkippingSplitLines(rawBuffer, headerStart);
        int start = headerStart - (GPGSIG_HEADER.length + 1);
        if (end < rawBuffer.length) {
            end++;
        }
        byte[] payload = new byte[rawBuffer.length - (end - start)];
        System.arraycopy(rawBuffer, 0, payload, 0, start);
        System.arraycopy(rawBuffer, end, payload, start, rawBuffer.length - end);
        return payload;
    }

    private static final class PassphraseCredentialsProvider
            extends CredentialsProvider
    {
        private final String passphrase;

        private PassphraseCredentialsProvider(String passphrase)
        {
            this.passphrase = passphrase;
        }

        @Override
        public boolean isInteractive()
        {
            return false;
        }

        @Override
        public boolean supports(CredentialItem... items)
        {
            for (CredentialItem item : items) {
                if (!(item instanceof CredentialItem.InformationalMessage)
                        && !(item instanceof CredentialItem.Password)
                        && !(item instanceof CredentialItem.StringType)) {
                    return false;
                }
            }
            return true;
        }

        @Override
        public boolean get(URIish uri, CredentialItem... items)
        {
            for (CredentialItem item : items) {
                if (item instanceof CredentialItem.InformationalMessage) {
                    continue;
                }
                if (item instanceof CredentialItem.Password passwordItem) {
                    passwordItem.setValue(passphrase.toCharArray());
                }
                else if (item instanceof CredentialItem.StringType stringItem) {
                    stringItem.setValue(passphrase);
                }
                else {
                    return false;
                }
            }
            return true;
        }
    }
}
