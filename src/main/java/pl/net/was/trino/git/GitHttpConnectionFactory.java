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
import com.google.common.collect.ImmutableList;
import io.trino.spi.TrinoException;
import org.eclipse.jgit.transport.http.HttpConnection;
import org.eclipse.jgit.transport.http.HttpConnectionFactory2;
import org.eclipse.jgit.transport.http.JDKHttpConnectionFactory;

import javax.net.ssl.HostnameVerifier;
import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.KeyManager;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ProtocolException;
import java.net.Proxy;
import java.net.Socket;
import java.net.SocketAddress;
import java.net.URL;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyManagementException;
import java.security.KeyStore;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.security.cert.X509Certificate;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.IntSupplier;

import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static pl.net.was.trino.git.GitErrorCode.GIT_OPEN_ERROR;

final class GitHttpConnectionFactory
        implements HttpConnectionFactory2
{
    private static final int MAX_PROXY_HEADER_LINE_LENGTH = 8_192;
    private static final int MAX_PROXY_HEADER_COUNT = 100;
    private static final TrustManager[] TRUST_ALL = new TrustManager[] {
            new X509TrustManager()
            {
                @Override
                public X509Certificate[] getAcceptedIssuers()
                {
                    return new X509Certificate[0];
                }

                @Override
                public void checkClientTrusted(X509Certificate[] certs, String authType) {}

                @Override
                public void checkServerTrusted(X509Certificate[] certs, String authType) {}
            },
    };

    private final JDKHttpConnectionFactory delegate = new JDKHttpConnectionFactory();
    private final boolean sslVerify;
    private final Optional<TrustManager[]> trustManagers;
    private final Optional<Proxy> proxy;
    private final Optional<InetSocketAddress> proxyAddress;
    private final Optional<String> proxyAuthorizationHeader;

    GitHttpConnectionFactory(RepositoryCredentials credentials)
    {
        requireNonNull(credentials, "credentials is null");
        this.sslVerify = credentials.httpSslVerify();
        if (!sslVerify) {
            this.trustManagers = Optional.of(TRUST_ALL);
        }
        else if (credentials.httpSslTruststorePath().isPresent()) {
            this.trustManagers = Optional.of(loadTrustManagers(
                    credentials.httpSslTruststorePath().orElseThrow(),
                    credentials.httpSslTruststorePassword()));
        }
        else {
            this.trustManagers = Optional.empty();
        }
        if (credentials.httpProxyHost().isPresent()) {
            InetSocketAddress address = InetSocketAddress.createUnresolved(
                    credentials.httpProxyHost().orElseThrow(),
                    credentials.httpProxyPort().orElseThrow());
            this.proxyAddress = Optional.of(address);
            this.proxy = Optional.of(new Proxy(Proxy.Type.HTTP, address));
        }
        else {
            this.proxyAddress = Optional.empty();
            this.proxy = Optional.empty();
        }
        if (credentials.httpProxyUsername().isPresent()) {
            String token = credentials.httpProxyUsername().orElseThrow() + ":" + credentials.httpProxyPassword().orElse("");
            this.proxyAuthorizationHeader = Optional.of("Basic " + Base64.getEncoder().encodeToString(token.getBytes(UTF_8)));
        }
        else {
            this.proxyAuthorizationHeader = Optional.empty();
        }
    }

    @Override
    public HttpConnection create(URL url)
            throws IOException
    {
        return create(url, null);
    }

    @Override
    public HttpConnection create(URL url, Proxy requestedProxy)
            throws IOException
    {
        // for HTTPS through a configured HTTP proxy, establish an explicit CONNECT tunnel with per-repo Proxy-Authorization
        if ("https".equalsIgnoreCase(url.getProtocol()) && proxyAddress.isPresent()) {
            return new TunnelingHttpsConnection(url, proxyAddress.orElseThrow(), proxyAuthorizationHeader);
        }
        Proxy effectiveProxy = proxy.orElse(requestedProxy);
        HttpConnection connection = effectiveProxy == null
                ? delegate.create(url)
                : delegate.create(url, effectiveProxy);
        if (proxyAuthorizationHeader.isPresent() && effectiveProxy != null && effectiveProxy.type() != Proxy.Type.DIRECT) {
            connection.setRequestProperty("Proxy-Authorization", proxyAuthorizationHeader.orElseThrow());
        }
        return connection;
    }

    @Override
    public GitSession newSession()
    {
        return new GitSession()
        {
            @Override
            public HttpConnection configure(HttpConnection connection, boolean ignoredSslVerify)
                    throws GeneralSecurityException
            {
                if (!"https".equalsIgnoreCase(connection.getURL().getProtocol())) {
                    return connection;
                }
                if (trustManagers.isPresent()) {
                    connection.configure(null, trustManagers.orElseThrow(), null);
                }
                if (!sslVerify) {
                    connection.setHostnameVerifier((_, _) -> true);
                }
                return connection;
            }

            @Override
            public void close() {}
        };
    }

    private static TrustManager[] loadTrustManagers(Path truststorePath, Optional<String> password)
    {
        char[] passwordChars = password.map(String::toCharArray).orElse(null);
        try {
            KeyStore keyStore = KeyStore.getInstance(truststorePath.toFile(), passwordChars);
            TrustManagerFactory factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            factory.init(keyStore);
            return factory.getTrustManagers();
        }
        catch (GeneralSecurityException | IOException e) {
            throw new TrinoException(GIT_OPEN_ERROR, "Failed to load TLS truststore (" + e.getClass().getSimpleName() + ")", e);
        }
    }

    /**
     * Opens an HTTPS connection over an explicit HTTP CONNECT proxy tunnel so per-repository proxy Basic credentials
     * work without modifying JVM-wide Authenticator or jdk.http.auth.tunneling settings.
     */
    private static final class TunnelingHttpsConnection
            implements HttpConnection
    {
        private final HttpsURLConnection connection;
        private final InetSocketAddress proxyAddress;
        private final Optional<String> proxyAuthorizationHeader;
        private int connectTimeoutMillis;
        private int readTimeoutMillis;

        private TunnelingHttpsConnection(URL url, InetSocketAddress proxyAddress, Optional<String> proxyAuthorizationHeader)
                throws IOException
        {
            this.connection = (HttpsURLConnection) url.openConnection(Proxy.NO_PROXY);
            this.proxyAddress = proxyAddress;
            this.proxyAuthorizationHeader = proxyAuthorizationHeader;
            // install the tunneling factory with default TLS trust managers up front; configure() may replace trust managers
            installTunnelFactory(defaultSslSocketFactory());
        }

        @Override
        public int getResponseCode()
                throws IOException
        {
            return connection.getResponseCode();
        }

        @Override
        public URL getURL()
        {
            return connection.getURL();
        }

        @Override
        public String getResponseMessage()
                throws IOException
        {
            return connection.getResponseMessage();
        }

        @Override
        public Map<String, List<String>> getHeaderFields()
        {
            return connection.getHeaderFields();
        }

        @Override
        public void setRequestProperty(String key, String value)
        {
            connection.setRequestProperty(key, value);
        }

        @Override
        public void setRequestMethod(String method)
                throws ProtocolException
        {
            connection.setRequestMethod(method);
        }

        @Override
        public void setUseCaches(boolean useCaches)
        {
            connection.setUseCaches(useCaches);
        }

        @Override
        public void setConnectTimeout(int timeout)
        {
            this.connectTimeoutMillis = timeout;
            connection.setConnectTimeout(timeout);
        }

        @Override
        public void setReadTimeout(int timeout)
        {
            this.readTimeoutMillis = timeout;
            connection.setReadTimeout(timeout);
        }

        @Override
        public String getContentType()
        {
            return connection.getContentType();
        }

        @Override
        public InputStream getInputStream()
                throws IOException
        {
            return connection.getInputStream();
        }

        @Override
        public String getHeaderField(String name)
        {
            return connection.getHeaderField(name);
        }

        @Override
        public List<String> getHeaderFields(String name)
        {
            if (name == null) {
                return List.of();
            }
            ImmutableList.Builder<String> values = ImmutableList.builder();
            for (Map.Entry<String, List<String>> entry : connection.getHeaderFields().entrySet()) {
                if (name.equalsIgnoreCase(entry.getKey()) && entry.getValue() != null) {
                    values.addAll(entry.getValue());
                }
            }
            return values.build();
        }

        @Override
        public int getContentLength()
        {
            return connection.getContentLength();
        }

        @Override
        public void setInstanceFollowRedirects(boolean followRedirects)
        {
            connection.setInstanceFollowRedirects(followRedirects);
        }

        @Override
        public void setDoOutput(boolean doOutput)
        {
            connection.setDoOutput(doOutput);
        }

        @Override
        public void setFixedLengthStreamingMode(int contentLength)
        {
            connection.setFixedLengthStreamingMode(contentLength);
        }

        @Override
        public OutputStream getOutputStream()
                throws IOException
        {
            return connection.getOutputStream();
        }

        @Override
        public void setChunkedStreamingMode(int chunklen)
        {
            connection.setChunkedStreamingMode(chunklen);
        }

        @Override
        public String getRequestMethod()
        {
            return connection.getRequestMethod();
        }

        @Override
        public boolean usingProxy()
        {
            return true;
        }

        @Override
        public void connect()
                throws IOException
        {
            connection.connect();
        }

        @Override
        public void configure(KeyManager[] km, TrustManager[] tm, SecureRandom random)
                throws NoSuchAlgorithmException, KeyManagementException
        {
            SSLContext sslContext = SSLContext.getInstance("TLS");
            sslContext.init(km, tm, random);
            installTunnelFactory(sslContext.getSocketFactory());
        }

        @Override
        public void setHostnameVerifier(HostnameVerifier hostnameVerifier)
        {
            connection.setHostnameVerifier(hostnameVerifier);
        }

        private void installTunnelFactory(SSLSocketFactory baseFactory)
        {
            connection.setSSLSocketFactory(
                    new ProxyConnectSslSocketFactory(baseFactory, proxyAddress, proxyAuthorizationHeader, () -> connectTimeoutMillis, () -> readTimeoutMillis));
        }

        private static SSLSocketFactory defaultSslSocketFactory()
                throws IOException
        {
            try {
                return SSLContext.getDefault().getSocketFactory();
            }
            catch (NoSuchAlgorithmException e) {
                throw new IOException("Failed to obtain default SSLContext", e);
            }
        }
    }

    private static final class ProxyConnectSslSocketFactory
            extends SSLSocketFactory
    {
        private final SSLSocketFactory delegate;
        private final InetSocketAddress proxyAddress;
        private final Optional<String> proxyAuthorizationHeader;
        private final IntSupplier connectTimeoutMillis;
        private final IntSupplier readTimeoutMillis;

        private ProxyConnectSslSocketFactory(
                SSLSocketFactory delegate,
                InetSocketAddress proxyAddress,
                Optional<String> proxyAuthorizationHeader,
                IntSupplier connectTimeoutMillis,
                IntSupplier readTimeoutMillis)
        {
            this.delegate = delegate;
            this.proxyAddress = proxyAddress;
            this.proxyAuthorizationHeader = proxyAuthorizationHeader;
            this.connectTimeoutMillis = connectTimeoutMillis;
            this.readTimeoutMillis = readTimeoutMillis;
        }

        @Override
        public String[] getDefaultCipherSuites()
        {
            return delegate.getDefaultCipherSuites();
        }

        @Override
        public String[] getSupportedCipherSuites()
        {
            return delegate.getSupportedCipherSuites();
        }

        @Override
        public Socket createSocket()
        {
            // HttpsClient calls createSocket(), then connect(target, timeout), then wraps non-SSLSocket via createSocket(socket, host, port, true)
            return new ProxyTunnelSocket();
        }

        @Override
        public Socket createSocket(Socket socket, String host, int port, boolean autoClose)
                throws IOException
        {
            return delegate.createSocket(socket, host, port, autoClose);
        }

        @Override
        public Socket createSocket(String host, int port)
                throws IOException
        {
            return openTlsOverTunnel(host, port);
        }

        @Override
        public Socket createSocket(String host, int port, InetAddress localHost, int localPort)
                throws IOException
        {
            return openTlsOverTunnel(host, port);
        }

        @Override
        public Socket createSocket(InetAddress host, int port)
                throws IOException
        {
            return openTlsOverTunnel(host.getHostName(), port);
        }

        @Override
        public Socket createSocket(InetAddress address, int port, InetAddress localAddress, int localPort)
                throws IOException
        {
            return openTlsOverTunnel(address.getHostName(), port);
        }

        private Socket openTlsOverTunnel(String targetHost, int targetPort)
                throws IOException
        {
            ProxyTunnelSocket tunnel = new ProxyTunnelSocket();
            try {
                tunnel.connectToTarget(targetHost, targetPort, Math.max(0, connectTimeoutMillis.getAsInt()));
                return delegate.createSocket(tunnel, targetHost, targetPort, true);
            }
            catch (Throwable t) {
                try {
                    tunnel.close();
                }
                catch (IOException suppressed) {
                    t.addSuppressed(suppressed);
                }
                if (t instanceof IOException ioException) {
                    throw ioException;
                }
                throw new IOException("Failed to establish HTTPS proxy tunnel", t);
            }
        }

        private final class ProxyTunnelSocket
                extends Socket
        {
            private ProxyTunnelSocket()
            {
                super(Proxy.NO_PROXY);
            }

            @Override
            public void connect(SocketAddress endpoint)
                    throws IOException
            {
                connect(endpoint, Math.max(0, connectTimeoutMillis.getAsInt()));
            }

            @Override
            public void connect(SocketAddress endpoint, int timeout)
                    throws IOException
            {
                if (!(endpoint instanceof InetSocketAddress target)) {
                    throw new IOException("Unsupported socket endpoint for HTTP CONNECT tunnel: " + endpoint);
                }
                connectToTarget(target.getHostString(), target.getPort(), timeout);
            }

            private void connectToTarget(String targetHost, int targetPort, int timeout)
                    throws IOException
            {
                int effectiveConnectTimeout = timeout > 0 ? timeout : Math.max(0, connectTimeoutMillis.getAsInt());
                InetSocketAddress resolvedProxy = new InetSocketAddress(proxyAddress.getHostString(), proxyAddress.getPort());
                super.connect(resolvedProxy, effectiveConnectTimeout);
                try {
                    int readTimeout = Math.max(0, readTimeoutMillis.getAsInt());
                    if (readTimeout > 0) {
                        setSoTimeout(readTimeout);
                    }
                    String hostHeader = targetHost.contains(":") ? "[" + targetHost + "]:" + targetPort : targetHost + ":" + targetPort;
                    StringBuilder request = new StringBuilder();
                    request.append("CONNECT ").append(hostHeader).append(" HTTP/1.1\r\n");
                    request.append("Host: ").append(hostHeader).append("\r\n");
                    if (proxyAuthorizationHeader.isPresent()) {
                        request.append("Proxy-Authorization: ").append(proxyAuthorizationHeader.orElseThrow()).append("\r\n");
                    }
                    request.append("\r\n");
                    OutputStream out = getOutputStream();
                    out.write(request.toString().getBytes(ISO_8859_1));
                    out.flush();

                    InputStream in = getInputStream();
                    String statusLine = readAsciiLine(in);
                    if (statusLine == null || !isSuccessStatus(statusLine)) {
                        throw new IOException("Proxy CONNECT tunnel rejected: " + (statusLine == null ? "EOF" : statusLine));
                    }
                    // consume remaining proxy response headers up to the blank line
                    int headerCount = 0;
                    String headerLine;
                    do {
                        headerLine = readAsciiLine(in);
                        headerCount++;
                        if (headerCount > MAX_PROXY_HEADER_COUNT) {
                            throw new IOException("Proxy CONNECT response exceeded header limit");
                        }
                    }
                    while (headerLine != null && !headerLine.isEmpty());
                }
                catch (Throwable t) {
                    try {
                        close();
                    }
                    catch (IOException suppressed) {
                        t.addSuppressed(suppressed);
                    }
                    if (t instanceof IOException ioException) {
                        throw ioException;
                    }
                    throw new IOException("Failed to negotiate HTTP CONNECT proxy tunnel", t);
                }
            }
        }

        private static String readAsciiLine(InputStream in)
                throws IOException
        {
            StringBuilder line = new StringBuilder();
            int b;
            while ((b = in.read()) != -1) {
                if (b == '\n') {
                    break;
                }
                if (b != '\r') {
                    if (line.length() >= MAX_PROXY_HEADER_LINE_LENGTH) {
                        throw new IOException("Proxy CONNECT response line exceeded limit");
                    }
                    line.append((char) b);
                }
            }
            if (b == -1 && line.isEmpty()) {
                return null;
            }
            return line.toString();
        }

        private static boolean isSuccessStatus(String statusLine)
        {
            List<String> parts = Splitter.on(' ').splitToList(statusLine);
            return parts.size() >= 2 && parts.get(0).startsWith("HTTP/1.") && "200".equals(parts.get(1));
        }
    }
}
