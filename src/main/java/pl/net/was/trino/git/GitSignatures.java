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

import java.util.Optional;

import static java.nio.charset.StandardCharsets.UTF_8;

final class GitSignatures
{
    private GitSignatures() {}

    static boolean isSigned(byte[] rawSignature)
    {
        return rawSignature != null && rawSignature.length > 0;
    }

    static Optional<String> signatureType(byte[] rawSignature)
    {
        if (!isSigned(rawSignature)) {
            return Optional.empty();
        }
        String text = new String(rawSignature, UTF_8);
        if (text.contains("-----BEGIN PGP SIGNATURE-----")) {
            return Optional.of("gpg");
        }
        if (text.contains("-----BEGIN SSH SIGNATURE-----")) {
            return Optional.of("ssh");
        }
        if (text.contains("-----BEGIN SIGNED MESSAGE-----") || text.contains("-----BEGIN PKCS7-----")) {
            return Optional.of("x509");
        }
        return Optional.of("unknown");
    }

    static Optional<String> signatureText(byte[] rawSignature)
    {
        if (!isSigned(rawSignature)) {
            return Optional.empty();
        }
        return Optional.of(new String(rawSignature, UTF_8));
    }
}
