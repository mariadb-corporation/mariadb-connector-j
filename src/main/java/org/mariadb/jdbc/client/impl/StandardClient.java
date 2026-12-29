// SPDX-License-Identifier: LGPL-2.1-or-later
// Copyright (c) 2012-2014 Monty Program Ab
// Copyright (c) 2015-2026 MariaDB plc
package org.mariadb.jdbc.client.impl;

import static org.mariadb.jdbc.client.impl.ConnectionHelper.enabledSslCipherSuites;
import static org.mariadb.jdbc.client.impl.ConnectionHelper.enabledSslProtocolSuites;
import static org.mariadb.jdbc.util.constants.Capabilities.SSL;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.cert.CertificateException;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLTimeoutException;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.TimeZone;
import java.util.concurrent.Executor;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.net.ssl.SNIHostName;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import org.mariadb.jdbc.Configuration;
import org.mariadb.jdbc.HostAddress;
import org.mariadb.jdbc.ServerPreparedStatement;
import org.mariadb.jdbc.client.Client;
import org.mariadb.jdbc.client.Completion;
import org.mariadb.jdbc.client.Context;
import org.mariadb.jdbc.client.ReadableByteBuf;
import org.mariadb.jdbc.client.context.BaseContext;
import org.mariadb.jdbc.client.context.RedoContext;
import org.mariadb.jdbc.client.result.Result;
import org.mariadb.jdbc.client.socket.Reader;
import org.mariadb.jdbc.client.socket.Writer;
import org.mariadb.jdbc.client.socket.impl.CompressInputStream;
import org.mariadb.jdbc.client.socket.impl.CompressOutputStream;
import org.mariadb.jdbc.client.socket.impl.UnixDomainSocket;
import org.mariadb.jdbc.client.tls.TlsContext;
import org.mariadb.jdbc.client.util.ClosableLock;
import org.mariadb.jdbc.client.util.MutableByte;
import org.mariadb.jdbc.export.ExceptionFactory;
import org.mariadb.jdbc.export.MaxAllowedPacketException;
import org.mariadb.jdbc.export.Prepare;
import org.mariadb.jdbc.export.SslMode;
import org.mariadb.jdbc.message.ClientMessage;
import org.mariadb.jdbc.message.client.ClosePreparePacket;
import org.mariadb.jdbc.message.client.HandshakeResponse;
import org.mariadb.jdbc.message.client.QueryPacket;
import org.mariadb.jdbc.message.client.QuitPacket;
import org.mariadb.jdbc.message.client.SslRequestPacket;
import org.mariadb.jdbc.message.server.AuthSwitchPacket;
import org.mariadb.jdbc.message.server.ErrorPacket;
import org.mariadb.jdbc.message.server.InitialHandshakePacket;
import org.mariadb.jdbc.message.server.OkPacket;
import org.mariadb.jdbc.message.server.PrepareResultPacket;
import org.mariadb.jdbc.plugin.AuthenticationPlugin;
import org.mariadb.jdbc.plugin.AuthenticationPluginFactory;
import org.mariadb.jdbc.plugin.Credential;
import org.mariadb.jdbc.plugin.CredentialPlugin;
import org.mariadb.jdbc.plugin.TlsSocketPlugin;
import org.mariadb.jdbc.plugin.authentication.AuthenticationPluginLoader;
import org.mariadb.jdbc.plugin.authentication.standard.DummyFallbackPlugin;
import org.mariadb.jdbc.plugin.authentication.standard.NativePasswordPlugin;
import org.mariadb.jdbc.plugin.tls.TlsSocketPluginLoader;
import org.mariadb.jdbc.util.IPUtility;
import org.mariadb.jdbc.util.Security;
import org.mariadb.jdbc.util.StringUtils;
import org.mariadb.jdbc.util.constants.Capabilities;
import org.mariadb.jdbc.util.constants.ServerStatus;
import org.mariadb.jdbc.util.log.Logger;
import org.mariadb.jdbc.util.log.Loggers;

/** Connection client */
public class StandardClient implements Client, AutoCloseable {
  private static final Logger logger = Loggers.getLogger(StandardClient.class);

  /** maximum number of authentication switch requests a server may send during connection */
  private static final int MAX_AUTHENTICATION_SWITCH = 10;

  private static final String NATIVE_PASSWORD_PLUGIN = "mysql_native_password";

  /** connection exception factory */
  protected final ExceptionFactory exceptionFactory;

  private static final Pattern REDIRECT_PATTERN =
      Pattern.compile(
          "(mariadb|mysql):\\/\\/(([^/@:]+)?(:([^/]+))?@)?(([^/:]+)(:([0-9]+))?)(\\/([^?]+)(\\?(.*))?)?$",
          Pattern.CASE_INSENSITIVE | Pattern.DOTALL);

  /** connection socket: the TLS socket once TLS is negotiated, the transport socket before */
  private Socket socket;

  /** whether the transport is a unix domain socket (a MitM-proof connection method) */
  private boolean unixSocketTransport;

  private final MutableByte sequence = new MutableByte();
  private final MutableByte compressionSequence = new MutableByte();
  private final ClosableLock lock;
  private Configuration conf;
  private AuthenticationPlugin authPlugin;
  private HostAddress hostAddress;
  private final boolean disablePipeline;

  /** connection context */
  protected Context context;

  /** packet writer */
  protected Writer writer;

  private boolean closed = false;
  private Reader reader;
  private byte[] certFingerprint = null;
  private org.mariadb.jdbc.Statement streamStmt = null;
  private ClientMessage streamMsg = null;
  private int socketTimeout;
  private final long connectDeadlineNs;

  private final Consumer<String> redirectConsumer = this::redirect;

  /**
   * Constructor
   *
   * @param conf configuration
   * @param hostAddress host
   * @param lock thread locker
   * @param skipPostCommands must connection post command be skipped
   * @throws SQLException if connection fails
   */
  @SuppressWarnings({"this-escape"})
  public StandardClient(
      Configuration conf, HostAddress hostAddress, ClosableLock lock, boolean skipPostCommands)
      throws SQLException {

    this.connectDeadlineNs = System.nanoTime() + conf.connectTimeout() * 1_000_000L;
    this.conf = conf;
    this.lock = lock;
    this.hostAddress = hostAddress;
    this.exceptionFactory = new ExceptionFactory(conf, hostAddress);
    this.disablePipeline = conf.disablePipeline();
    this.socketTimeout = conf.socketTimeout();
    this.socket = ConnectionHelper.connectSocket(conf, hostAddress);
    this.unixSocketTransport = socket instanceof UnixDomainSocket;
    try {
      setupConnection(skipPostCommands);
    } catch (SQLException e) {
      handleConnectionError(e);
    } catch (SocketTimeoutException e) {
      handleTimeoutError(e);
    } catch (IOException e) {
      handleIOError(e);
    } catch (RuntimeException e) {
      handleUnexpectedExchangeError(e);
    }
  }

  private void setupConnection(boolean skipPostCommands) throws SQLException, IOException {
    OutputStream out = socket.getOutputStream();
    InputStream in = socket.getInputStream();
    assignStream(out, in, conf, null);
    configureTimeout();

    InitialHandshakePacket handshake = handleServerHandshake();
    long clientCapabilities = setupClientCapabilities(handshake);

    SSLSocket sslSocket = handleSSLConnection(handshake, clientCapabilities);
    if (sslSocket != null) {
      this.socket = sslSocket;
      out = new BufferedOutputStream(sslSocket.getOutputStream(), 16384);
      in = sslSocket.getInputStream();
      assignStream(out, in, conf, handshake.getThreadId());
    }

    handleAuthentication(handshake, clientCapabilities);
    setupCompression(in, out, clientCapabilities, handshake.getThreadId());

    // authentication is over: raise the send/receive limit from the 1Mb connection-phase cap to
    // the configured maxAllowedPacket (null = no explicit limit).
    this.writer.setMaxAllowedPacket(conf.maxAllowedPacket());
    this.reader.setMaxAllowedPacket(conf.maxAllowedPacket());

    // From now on, any server-side charset change to non-utf8 (i.e. a user SET NAMES) is
    // rejected by BaseContext.setCharset, which closes the socket via the connection-closer
    // wired at context construction so the dead session can't be reused.
    this.context.setInitialized();

    if (!skipPostCommands) {
      postConnectionQueries();
    }
    setSocketTimeout(conf.socketTimeout());
  }

  private void setupCompression(
      InputStream in, OutputStream out, long clientCapabilities, long threadId) {
    if ((clientCapabilities & Capabilities.COMPRESS) != 0) {
      assignStream(
          new CompressOutputStream(out, compressionSequence),
          new CompressInputStream(new BufferedInputStream(in, 16384), compressionSequence),
          conf,
          threadId);
    }
  }

  private SSLSocket handleSSLConnection(InitialHandshakePacket handshake, long clientCapabilities)
      throws SQLException, IOException {

    updateThreadIds(handshake);

    Configuration conf = context.getConf();
    SslMode sslMode = determineSslMode(conf);

    if (sslMode == SslMode.DISABLE
        || (sslMode == SslMode.ALLOW && !context.hasServerCapability(SSL))) {
      return null;
    }

    validateServerSslCapability();
    sendSslRequest(handshake, clientCapabilities);

    TlsSocketPlugin socketPlugin = TlsSocketPluginLoader.get(conf.tlsSocketType());
    // the TLS context belongs to the configuration: its connections resume each other's session
    TlsContext tlsContext = conf.tlsContext(hostAddress, context.getExceptionFactory());
    SSLSocket sslSocket = socketPlugin.createSocket(socket, tlsContext.socketFactory(), peerHost());
    configureSslSocket(sslSocket, conf, sslMode);
    handleSslHandshake(sslSocket, tlsContext, sslMode);
    return sslSocket;
  }

  /**
   * Host name the connection was made with, as JSSE expects it (no trailing dot), or null when
   * connecting through a unix socket or a pipe.
   */
  private String peerHost() {
    if (hostAddress == null || hostAddress.host == null) return null;
    String host = IPUtility.stripTrailingDot(hostAddress.host);
    return host.isEmpty() ? null : host;
  }

  private void updateThreadIds(InitialHandshakePacket handshake) {
    this.reader.setServerThreadId(handshake.getThreadId(), hostAddress);
    this.writer.setServerThreadId(handshake.getThreadId(), hostAddress);
  }

  private SslMode determineSslMode(Configuration conf) {
    return hostAddress.sslMode == null ? conf.sslMode() : hostAddress.sslMode;
  }

  private void validateServerSslCapability() throws SQLException {
    if (!context.hasServerCapability(Capabilities.SSL)) {
      throw context
          .getExceptionFactory()
          .create(
              "Trying to connect with ssl, but ssl not enabled in the server. TLS is enabled by"
                  + " default, set sslMode=disable to permit unencrypted connection",
              "08000");
    }
  }

  private void sendSslRequest(InitialHandshakePacket handshake, long clientCapabilities)
      throws IOException {
    SslRequestPacket.create(
            clientCapabilities | Capabilities.SSL, (byte) handshake.getDefaultCollation())
        .encode(writer, context);
  }

  private void configureSslSocket(SSLSocket sslSocket, Configuration conf, SslMode sslMode)
      throws SQLException {
    enabledSslProtocolSuites(sslSocket, conf);
    enabledSslCipherSuites(sslSocket, conf);
    sslSocket.setUseClientMode(true);

    String peerHost = peerHost();
    SSLParameters params = sslSocket.getSSLParameters();
    // RFC 6066 §3 : SNI carries the hostname without trailing dot, and never an IP literal
    if (peerHost != null && !IPUtility.isInetAddress(peerHost)) {
      params.setServerNames(List.of(new SNIHostName(peerHost)));
    }
    // verify-full: hostname verification is JSSE's standard endpoint identification, done by the
    // trust manager during the handshake against the certificate SAN (or CN when there is no SAN)
    if ((sslMode == SslMode.VERIFY_FULL || sslMode == SslMode.ALLOW) && peerHost != null) {
      params.setEndpointIdentificationAlgorithm("HTTPS");
    }
    sslSocket.setSSLParameters(params);
  }

  private void handleSslHandshake(SSLSocket sslSocket, TlsContext tlsContext, SslMode sslMode)
      throws IOException, SQLException {
    try {
      sslSocket.startHandshake();
    } catch (SSLHandshakeException e) {
      if ((sslMode == SslMode.VERIFY_FULL || sslMode == SslMode.ALLOW) && isIdentityFailure(e)) {
        throw context
            .getExceptionFactory()
            .create(
                "SSL hostname verification failed : "
                    + e.getMessage()
                    + "\nThis verification can be disabled using the sslMode to VERIFY_CA "
                    + "but won't prevent man-in-the-middle attacks anymore",
                "08006",
                e);
      }
      throw e;
    }
    // Is the identity of the server still to be validated during authentication (certificate the
    // trust store does not validate) ? Asked from the TLS session, the same way whether JSSE has
    // created it for this connection or resumed the one of a previous connection: a resumed
    // session has not gone through the trust manager. Nothing is remembered of a previous
    // validation: each connection proves the fingerprint again.
    try {
      certFingerprint = tlsContext.fingerprintToValidate(sslSocket.getSession());
    } catch (CertificateException e) {
      SSLHandshakeException failure =
          new SSLHandshakeException(
              "Server certificate of the TLS session rejected: " + e.getMessage());
      failure.initCause(e);
      throw failure;
    }
  }

  /**
   * JSSE reports an endpoint identification failure as a CertificateException in the cause chain.
   */
  private static boolean isIdentityFailure(SSLHandshakeException e) {
    for (Throwable t = e; t != null; t = t.getCause()) {
      if (t instanceof CertificateException && t.getMessage() != null) {
        String msg = t.getMessage();
        return msg.startsWith("No subject alternative") || msg.startsWith("No name matching");
      }
    }
    return false;
  }

  private void configureTimeout() throws SQLException {
    if (conf.connectTimeout() > 0) {
      setSocketTimeout(conf.connectTimeout());
    } else if (conf.socketTimeout() > 0) {
      setSocketTimeout(conf.socketTimeout());
    }
  }

  private InitialHandshakePacket handleServerHandshake() throws SQLException, IOException {
    ReadableByteBuf buf = reader.readReusablePacket(logger.isTraceEnabled());
    if (buf.getByte() == -1) {
      throwHandshakeError(buf);
    }
    return InitialHandshakePacket.decode(buf);
  }

  private void throwHandshakeError(ReadableByteBuf buf) throws SQLException {
    ErrorPacket errorPacket = new ErrorPacket(buf, null);
    throw this.exceptionFactory.create(
        errorPacket.getMessage(), errorPacket.getSqlState(), errorPacket.getErrorCode());
  }

  private long setupClientCapabilities(InitialHandshakePacket handshake) {
    this.exceptionFactory.setThreadId(handshake.getThreadId());
    long capabilities =
        ConnectionHelper.initializeClientCapabilities(
            conf, handshake.getCapabilities(), hostAddress);

    initializeContext(handshake, capabilities);
    this.reader.setServerThreadId(handshake.getThreadId(), hostAddress);
    this.writer.setServerThreadId(handshake.getThreadId(), hostAddress);
    return capabilities;
  }

  private void initializeContext(InitialHandshakePacket handshake, long clientCapabilities) {
    PrepareCache cache =
        conf.cachePrepStmts() ? new PrepareCache(conf.prepStmtCacheSize(), this) : null;

    Boolean isLoopback = null;
    if (socket.getInetAddress() != null) isLoopback = socket.getInetAddress().isLoopbackAddress();
    this.context =
        conf.transactionReplay()
            ? new RedoContext(
                hostAddress,
                handshake,
                clientCapabilities,
                conf,
                exceptionFactory,
                cache,
                isLoopback,
                this::destroySocket)
            : new BaseContext(
                hostAddress,
                handshake,
                clientCapabilities,
                conf,
                exceptionFactory,
                cache,
                isLoopback,
                this::destroySocket);
  }

  private void handleAuthentication(InitialHandshakePacket handshake, long clientCapabilities)
      throws IOException, SQLException {
    String authType = determineAuthType(handshake);
    Credential credential =
        ConnectionHelper.loadCredential(conf.credentialPlugin(), conf, hostAddress);

    byte[] seed = handshake.getSeed();
    if (authType != null
        && authType.equals(handshake.getAuthenticationPluginType())
        && !AuthenticationPluginLoader.isKnown(authType)) {
      // The plugin of the server handshake is the one the server expects accounts to use
      // (MDEV-12320), and the driver does not know it. Like MariaDB Connector/C, nothing is
      // answered: the server requests the plugin of the account with an authentication switch.
      DummyFallbackPlugin fallbackPlugin = new DummyFallbackPlugin();
      fallbackPlugin.request(authType);
      authPlugin = fallbackPlugin;
      authType = DummyFallbackPlugin.TYPE;
    } else {
      AuthenticationPluginFactory authPluginFactory;
      try {
        authPluginFactory = AuthenticationPluginLoader.get(authType, conf);
      } catch (SQLException e) {
        // The plugin of the server handshake is the one the server expects accounts to use
        // (MDEV-12320), not a request: when the driver cannot use it, mysql_native_password is
        // answered if permitted, the server requesting the plugin of the account if it differs.
        if (NATIVE_PASSWORD_PLUGIN.equals(authType)
            || !authType.equals(handshake.getAuthenticationPluginType())) {
          throw e;
        }
        try {
          authPluginFactory = AuthenticationPluginLoader.get(NATIVE_PASSWORD_PLUGIN, conf);
        } catch (SQLException nativeNotPermitted) {
          throw e;
        }
        authType = NATIVE_PASSWORD_PLUGIN;
        seed = handshake.getScramble();
      }
      if (authPluginFactory.requireSecure()
          && !context.hasClientCapability(SSL)
          && !(socket instanceof UnixDomainSocket)) {
        throw context
            .getExceptionFactory()
            .create(
                "Cannot use authentication plugin "
                    + authType
                    + " if SSL is not enabled (a clear-text password plugin requires TLS or a local"
                    + " unix socket).",
                "08000");
      }

      authPlugin = authPluginFactory.initialize(credential, seed, conf, hostAddress);
    }

    // nothing is sent when the plugin the server proposes is not known
    if (certFingerprint != null
        && !unixSocketTransport
        && ((!authPlugin.isMitMProof() && !(authPlugin instanceof DummyFallbackPlugin))
            || credential.password() == null
            || credential.password().isEmpty())) {
      throw context
          .getExceptionFactory()
          .create(
              String.format(
                  "Cannot use authentication plugin %s with a Self signed certificates."
                      + " Either set sslMode=trust, use password with a MitM-Proof"
                      + " authentication plugin or provide server certificate to client",
                  authType));
    }
    // The server proposes the plugin it expects the account to use (MDEV-12320): answering with
    // that plugin in the handshake response saves an authentication switch. Without password,
    // the answer stays the one of mysql_native_password, such accounts using it most of the time.
    byte[] pluginAuthData =
        credential.password() == null || credential.password().isEmpty()
            ? null
            : authPlugin.handshakeResponse(context);
    if (pluginAuthData == null && !"mysql_clear_password".equals(authType)) {
      // answer is the one of mysql_native_password: this is then the plugin the server
      // certificate is validated with, unless the server requests another plugin
      authPlugin = new NativePasswordPlugin(credential.password(), handshake.getScramble());
    }

    writer.permitTrace(false);
    sendHandshakeResponse(handshake, clientCapabilities, credential, authType, pluginAuthData);
    writer.flush();

    authenticationHandler(credential, hostAddress, pluginAuthData != null);
  }

  private String determineAuthType(InitialHandshakePacket handshake) {
    String authType = handshake.getAuthenticationPluginType();
    CredentialPlugin credPlugin = conf.credentialPlugin();
    if (credPlugin != null && credPlugin.defaultAuthenticationPluginType() != null) {
      authType = credPlugin.defaultAuthenticationPluginType();
    }
    return authType;
  }

  private void handleConnectionError(SQLException e) throws SQLException {
    destroySocket();
    throw e;
  }

  private void handleTimeoutError(SocketTimeoutException e) throws SQLTimeoutException {
    destroySocket();
    throw new SQLTimeoutException(
        String.format("Socket timeout when connecting to %s. %s", hostAddress, e.getMessage()),
        "08000",
        e);
  }

  private void handleIOError(IOException e) throws SQLException {
    destroySocket();
    throw exceptionFactory.create(
        String.format("Could not connect to %s : %s", hostAddress, e.getMessage()), "08000", e);
  }

  /**
   * A malformed server packet must not escape as an unchecked exception, nor leak the socket.
   *
   * @param e unchecked exception thrown while connecting
   * @throws SQLException always
   */
  private void handleUnexpectedExchangeError(RuntimeException e) throws SQLException {
    destroySocket();
    throw exceptionFactory.create(
        String.format("Could not connect to %s : unexpected server exchange (%s)", hostAddress, e),
        "08000",
        e);
  }

  private void sendHandshakeResponse(
      InitialHandshakePacket handshake,
      long clientCapabilities,
      Credential credential,
      String authType,
      byte[] pluginAuthData)
      throws IOException {
    new HandshakeResponse(
            credential,
            authType,
            context.getSeed(),
            pluginAuthData,
            conf,
            hostAddress.host,
            clientCapabilities,
            (byte) handshake.getDefaultCollation())
        .encode(writer, context);
  }

  /**
   * Indicate if the connection phase has exhausted the connectTimeout budget. connectTimeout is
   * applied as a socket timeout during connection, so it bounds each individual read, but not their
   * number: without this check a malicious server can keep a client in the authentication phase
   * forever by sending an endless stream of authentication switch requests.
   *
   * @param deadlineNs monotonic deadline ({@link System#nanoTime()} based)
   * @param connectTimeout configured connect timeout, in milliseconds, zero meaning no timeout
   * @return true if connectTimeout is set and the deadline is reached
   */
  static boolean connectDeadlineReached(long deadlineNs, int connectTimeout) {
    return connectTimeout > 0 && System.nanoTime() - deadlineNs > 0;
  }

  /**
   * @param credential credential
   * @param hostAddress host address
   * @throws IOException if any socket error occurs
   * @throws SQLException if any other kind of issue occurs
   */
  public void authenticationHandler(Credential credential, HostAddress hostAddress)
      throws IOException, SQLException {
    authenticationHandler(credential, hostAddress, false);
  }

  /**
   * @param credential credential
   * @param hostAddress host address
   * @param pluginInHandshake true if the current authentication plugin has answered in the
   *     handshake response: the server may then continue the exchange with plugin data
   * @throws IOException if any socket error occurs
   * @throws SQLException if any other kind of issue occurs
   */
  private void authenticationHandler(
      Credential credential, HostAddress hostAddress, boolean pluginInHandshake)
      throws IOException, SQLException {

    writer.permitTrace(false);
    Configuration conf = context.getConf();
    ReadableByteBuf buf = reader.readReusablePacket();
    int authSwitchCount = 0;
    // answer to the plugins the driver does not know: one for the whole authentication, the
    // number of empty packets it answers being limited
    DummyFallbackPlugin fallbackPlugin =
        authPlugin instanceof DummyFallbackPlugin
            ? (DummyFallbackPlugin) authPlugin
            : new DummyFallbackPlugin();

    authentication_loop:
    while (true) {
      switch (buf.getByte() & 0xFF) {
        case 0xFE:
          // *************************************************************************************
          // Authentication Switch Request see
          // https://mariadb.com/kb/en/library/connection/#authentication-switch-request
          // *************************************************************************************
          // a legitimate connection needs a couple of switches at most. Bound their number so a
          // rogue server cannot keep the client in the authentication phase.
          if (++authSwitchCount > MAX_AUTHENTICATION_SWITCH) {
            throw context
                .getExceptionFactory()
                .create(
                    String.format(
                        "Too many authentication switch requests (maximum %s) during authentication"
                            + " phase with %s",
                        MAX_AUTHENTICATION_SWITCH, hostAddress),
                    "08000");
          }

          // each read is bounded by connectTimeout, but a rogue server can chain authentication
          // switches indefinitely, restarting that per-read timeout every time. The connection
          // phase as a whole must stay within the connectTimeout budget.
          if (connectDeadlineReached(connectDeadlineNs, conf.connectTimeout())) {
            throw context
                .getExceptionFactory()
                .create(
                    String.format(
                        "Connection timeout: connectTimeout (%sms) reached during authentication"
                            + " phase with %s",
                        conf.connectTimeout(), hostAddress),
                    "08000");
          }

          pluginInHandshake = false;
          AuthSwitchPacket authSwitchPacket = AuthSwitchPacket.decode(buf);
          if (!AuthenticationPluginLoader.isKnown(authSwitchPacket.getPlugin())) {
            // An account may have more than one authentication method: an empty packet is
            // answered to a plugin the driver does not know, for the server to request the next
            // method of the account, if any.
            fallbackPlugin.request(authSwitchPacket.getPlugin());
            authPlugin = fallbackPlugin;
            buf = authPlugin.process(writer, reader, context, certFingerprint != null);
            break;
          }
          AuthenticationPluginFactory authPluginFactory =
              AuthenticationPluginLoader.get(authSwitchPacket.getPlugin(), conf);
          if (authPluginFactory.requireSecure()
              && !context.hasClientCapability(SSL)
              && !(socket instanceof UnixDomainSocket)) {
            throw context
                .getExceptionFactory()
                .create(
                    "Cannot use authentication plugin "
                        + authPluginFactory.type()
                        + " if SSL is not enabled (a clear-text password plugin requires TLS or a"
                        + " local unix socket).",
                    "08000");
          }
          authPlugin =
              authPluginFactory.initialize(
                  credential, authSwitchPacket.getSeed(), conf, hostAddress);

          if (certFingerprint != null
              && !unixSocketTransport
              && (!authPlugin.isMitMProof()
                  || credential.password() == null
                  || credential.password().isEmpty())) {
            throw context
                .getExceptionFactory()
                .create(
                    String.format(
                        "Cannot use authentication plugin %s with a Self signed certificates."
                            + " Either set sslMode=trust, use password with a MitM-Proof"
                            + " authentication plugin or provide server certificate to client",
                        authPluginFactory.type()));
          }

          buf = authPlugin.process(writer, reader, context, certFingerprint != null);
          break;

        case 0xFF:
          // *************************************************************************************
          // ERR_Packet
          // see https://mariadb.com/kb/en/library/err_packet/
          // *************************************************************************************
          ErrorPacket errorPacket = new ErrorPacket(buf, context);
          throw context
              .getExceptionFactory()
              .create(
                  errorPacket.getMessage(), errorPacket.getSqlState(), errorPacket.getErrorCode());

        case 0x00:
          // *************************************************************************************
          // OK_Packet -> Authenticated !
          // see https://mariadb.com/kb/en/library/ok_packet/
          // *************************************************************************************
          OkPacket okPacket = OkPacket.parseWithInfo(buf, context);

          // ssl certificates validation using client password
          if (certFingerprint != null) {
            // need to ensure server certificates
            // pass only if :
            // * connection method is MitM-proof (e.g. unix socket)
            // * auth plugin is MitM-proof and check SHA2(user's hashed password, scramble,
            // certificate fingerprint)
            if (unixSocketTransport) break authentication_loop;
            if (!authPlugin.isMitMProof()
                || credential.password() == null
                || credential.password().isEmpty()
                || !validateFingerPrint(
                    authPlugin,
                    okPacket.getInfo(),
                    certFingerprint,
                    credential,
                    context.getSeed())) {
              throw context
                  .getExceptionFactory()
                  .create(
                      "Self signed certificates. Either set sslMode=trust, use password with a"
                          + " MitM-Proof authentication plugin or provide server certificate to"
                          + " client",
                      "08000");
            }
          }

          if (context.getRedirectUrl() != null
              && ((conf.permitRedirect() == null && redirectByDefault()) || Boolean.TRUE.equals(conf.permitRedirect())))
            redirect(context.getRedirectUrl());

          break authentication_loop;

        default:
          // *************************************************************************************
          // plugin data: only expected once, as the server answer to a plugin that began the
          // authentication in the handshake response (i.e. parsec ext-salt)
          // *************************************************************************************
          if (!pluginInHandshake) {
            throw context
                .getExceptionFactory()
                .create(
                    "unexpected data during authentication (header=" + (buf.getUnsignedByte()),
                    "08000");
          }
          pluginInHandshake = false;
          buf = authPlugin.processHandshakeData(buf, writer, reader, context);
          break;
      }
    }
    writer.permitTrace(true);
  }

  private static boolean validateFingerPrint(
      AuthenticationPlugin authPlugin,
      byte[] validationHash,
      byte[] fingerPrint,
      Credential credential,
      final byte[] seed) {
    if (validationHash.length == 0) return false;
    try {
      assert (validationHash[0] == 0x01); // SHA256 encryption

      byte[] hash = authPlugin.hash(credential);
      // authentication did not involve the password: nothing proves the server knows it
      if (hash == null) return false;

      final MessageDigest messageDigest = MessageDigest.getInstance("SHA-256");
      messageDigest.update(hash);
      messageDigest.update(seed);
      messageDigest.update(fingerPrint);

      final byte[] digest = messageDigest.digest();
      final String hashHex = StringUtils.byteArrayToHexString(digest);
      final String serverValidationHex =
          new String(validationHash, 1, validationHash.length - 1, StandardCharsets.US_ASCII);
      return MessageDigest.isEqual(
          hashHex.getBytes(StandardCharsets.US_ASCII),
          serverValidationHex.getBytes(StandardCharsets.US_ASCII));

    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 MessageDigest expected to be not available", e);
    }
  }

  /** Without permitRedirect, redirection is followed only on a fully verified TLS connection. */
  private boolean redirectByDefault() {
    if (unixSocketTransport) {   
      return true; 
    } 
    if (!(socket instanceof SSLSocket)) {
      return false;
    } 
    SslMode sslMode = determineSslMode(conf);
    return sslMode == SslMode.VERIFY_FULL
        || (sslMode == SslMode.ALLOW && context.hasClientCapability(SSL));
  }

  public void redirect(String redirectUrl) {
    if (redirectUrl != null
        && ((conf.permitRedirect() == null && redirectByDefault()) || Boolean.TRUE.equals(conf.permitRedirect()))) {
      // redirect only if not in a transaction
      if ((this.context.getServerStatus() & ServerStatus.IN_TRANSACTION) == 0) {
        this.context.setRedirectUrl(null);
        Matcher matcher = REDIRECT_PATTERN.matcher(redirectUrl);
        if (!matcher.matches()) {
          logger.error(
              "error parsing redirection string '"
                  + hidePassword(redirectUrl)
                  + "'. format must be"
                  + " 'mariadb/mysql://[<user>[:<password>]@]<host>[:<port>]/[<db>[?<opt1>=<value1>[&<opt2>=<value2>]]]'");
          return;
        }
        String redirectHost =
            matcher.group(7) != null
                ? URLDecoder.decode(matcher.group(7), StandardCharsets.UTF_8)
                : matcher.group(6);
        int redirectPort = matcher.group(9) != null ? Integer.parseInt(matcher.group(9)) : 3306;

        if (this.getHostAddress() != null
            && redirectHost.equals(this.getHostAddress().host)
            && redirectPort == this.getHostAddress().port) {
          // redirection to the same host, skip loop redirection
          return;
        }

        // actually only options accepted are user and password
        // there might be additional possible options in the future
        String redirectUser = matcher.group(3);
        String redirectPwd = matcher.group(5);
        Configuration.Builder redirectConfBuilder =
            this.context.getConf().toBuilder()
                .addresses(HostAddress.from(redirectHost, redirectPort, true));
        if (redirectUser != null) redirectConfBuilder.user(redirectUser);
        if (redirectPwd != null) redirectConfBuilder.password(redirectPwd);
        try {
          Configuration redirectConf = redirectConfBuilder.build();
          HostAddress redirectHostAddress = redirectConf.addresses().get(0);

          StandardClient redirectClient =
              new StandardClient(redirectConf, redirectHostAddress, lock, false);

          // properly close current connection
          this.close();
          logger.info("redirecting connection " + hostAddress + " to " + hidePassword(redirectUrl));
          // affect redirection to current client
          this.closed = false;
          this.socket = redirectClient.socket;
          this.unixSocketTransport = redirectClient.unixSocketTransport;
          this.conf = redirectConf;
          this.hostAddress = redirectHostAddress;
          this.context = redirectClient.context;
          this.writer = redirectClient.writer;
          this.reader = redirectClient.reader;

        } catch (SQLException e) {
          logger.error("fail to redirect to '" + hidePassword(redirectUrl) + "'");
        }
      } else {
        this.context.setRedirectUrl(redirectUrl);
      }
    } else {
      this.context.setRedirectUrl(null);
    }
  }

  /**
   * Mask the password of a redirection url (scheme://user:password@host...) so the credentials a
   * server embeds in {@code redirect_url} are not written to the logs.
   *
   * @param redirectUrl redirection url
   * @return url with the password component replaced by {@code ***}
   */
  public static String hidePassword(String redirectUrl) {
    if (redirectUrl == null) return null;
    return redirectUrl.replaceFirst("(://[^/@:]*:)[^/]*(@)", "$1***$2");
  }

  private void assignStream(OutputStream out, InputStream in, Configuration conf, Long threadId) {
    // start with the 1Mb connection-phase cap; raised to conf.maxAllowedPacket() once
    // authentication completes (see connect()).
    this.writer =
        new Writer(out, conf.maxQuerySizeToLog(), 1024 * 1024, sequence, compressionSequence);
    this.writer.setServerThreadId(threadId, hostAddress);
    this.reader = new Reader(in, conf, sequence);
    this.reader.setServerThreadId(threadId, hostAddress);
  }

  /** Closing socket in case of Connection error after socket creation. */
  protected void destroySocket() {
    closed = true;
    try {
      this.reader.close();
    } catch (IOException ee) {
      // eat exception
    }
    try {
      this.writer.close();
    } catch (IOException ee) {
      // eat exception
    }
    try {
      this.socket.close();
    } catch (IOException ee) {
      // eat exception
    }
  }

  /**
   * load server timezone and ensure this corresponds to client timezone
   *
   * @throws SQLException if any socket error.
   */
  private void handleTimezone() throws SQLException {
    if (conf.connectionTimeZone() == null || "LOCAL".equalsIgnoreCase(conf.connectionTimeZone())) {
      context.setConnectionTimeZone(TimeZone.getDefault());
    } else {
      String zoneId = conf.connectionTimeZone();
      if ("SERVER".equalsIgnoreCase(zoneId)) {
        try {
          Result res =
              (Result)
                  execute(new QueryPacket("SELECT @@time_zone, @@system_time_zone"), true).get(0);
          res.next();
          zoneId = res.getString(1);
          if ("SYSTEM".equals(zoneId)) {
            zoneId = res.getString(2);
          }
        } catch (SQLException sqle) {
          Result res =
              (Result)
                  execute(
                          new QueryPacket(
                              "SHOW VARIABLES WHERE Variable_name in ("
                                  + "'system_time_zone',"
                                  + "'time_zone')"),
                          true)
                      .get(0);
          String systemTimeZone = null;
          while (res.next()) {
            if ("system_time_zone".equals(res.getString(1))) {
              systemTimeZone = res.getString(2);
            } else {
              zoneId = res.getString(2);
            }
          }
          if ("SYSTEM".equals(zoneId)) {
            zoneId = systemTimeZone;
          }
        }
      }

      try {
        context.setConnectionTimeZone(TimeZone.getTimeZone(ZoneId.of(zoneId).normalized()));
      } catch (DateTimeException e) {
        try {
          context.setConnectionTimeZone(
              TimeZone.getTimeZone(ZoneId.of(zoneId, ZoneId.SHORT_IDS).normalized()));
        } catch (DateTimeException e2) {
          // unknown zone id
          throw new SQLException(String.format("Unknown zoneId %s", zoneId), e);
        }
      }
    }
  }

  private void postConnectionQueries() throws SQLException {
    List<String> commands = new ArrayList<>(8); // typical: timezone, session vars, init sql

    List<String> galeraAllowedStates =
        conf.galeraAllowedState() == null
            ? List.of()
            : List.of(conf.galeraAllowedState().split(","));

    if (hostAddress != null
        && Boolean.TRUE.equals(hostAddress.primary)
        && !galeraAllowedStates.isEmpty()) {
      commands.add("show status like 'wsrep_local_state'");
    }
    handleTimezone();
    String sessionVariableQuery = createSessionVariableQuery(context);
    if (sessionVariableQuery != null) commands.add(sessionVariableQuery);

    if (conf.database() != null
        && conf.createDatabaseIfNotExist()
        && (hostAddress == null || hostAddress.primary)) {
      String escapedDb = conf.database().replace("`", "``");
      commands.add("CREATE DATABASE IF NOT EXISTS `" + escapedDb + "`");
      commands.add("USE `" + escapedDb + "`");
    }

    if (conf.initSql() != null && !conf.initSql().isEmpty()) {
      String[] initialCommands = conf.initSql().split(";");
      Collections.addAll(commands, initialCommands);
    }

    if (!commands.isEmpty()) {
      try {
        List<Completion> res;
        ClientMessage[] msgs = new ClientMessage[commands.size()];
        for (int i = 0; i < commands.size(); i++) {
          msgs[i] = new QueryPacket(commands.get(i));
        }
        res =
            executePipeline(
                msgs,
                null,
                0,
                0L,
                ResultSet.CONCUR_READ_ONLY,
                ResultSet.TYPE_FORWARD_ONLY,
                false,
                true);

        if (hostAddress != null
            && Boolean.TRUE.equals(hostAddress.primary)
            && !galeraAllowedStates.isEmpty()) {
          ResultSet rs = (ResultSet) res.get(0);
          if (rs.next()) {
            if (!galeraAllowedStates.contains(rs.getString(2))) {
              throw exceptionFactory.create(
                  String.format("fail to validate Galera state (State is %s)", rs.getString(2)));
            }
          } else {
            throw exceptionFactory.create(
                "fail to validate Galera state (unknown 'wsrep_local_state' state)");
          }
          res.remove(0);
        }

      } catch (SQLException sqlException) {

        if (!conf.disconnectOnExpiredPasswords()
            && (sqlException.getErrorCode() == 1862 || sqlException.getErrorCode() == 1820)) {
          // password has expired, but configuration expressly permit sandbox mode.
          logger.info("connected in sandbox mode. only password change is permitted");
          return;
        }

        if (conf.timezone() != null && !"disable".equalsIgnoreCase(conf.timezone())) {
          // timezone is not valid
          throw exceptionFactory.create(
              String.format(
                  "Setting configured timezone '%s' fail on server.\n"
                      + "Look at https://mariadb.com/kb/en/mysql_tzinfo_to_sql/ to load tz data on"
                      + " server, or set timezone=disable to disable setting client timezone.",
                  conf.timezone()),
              "HY000",
              sqlException);
        }
        throw exceptionFactory.create(
            "Initialization command fail: " + sqlException.getMessage(), "08000", sqlException);
      }

      if (conf.returnMultiValuesGeneratedIds()) {
        ClientMessage query = new QueryPacket("SELECT @@auto_increment_increment");
        List<Completion> res = execute(query, true);
        ResultSet rs = (ResultSet) res.get(0);
        if (rs.next()) {
          context.setAutoIncrement(rs.getLong(1));
        }
      }
    }
  }

  /**
   * Creates a query string for setting session variables based on context and configuration.
   *
   * @param context the connection context
   * @return query string for setting session variables or null if no variables need to be set
   */
  public String createSessionVariableQuery(Context context) {
    List<String> sessionCommands = new ArrayList<>(8); // autocommit, truncation, tracking, etc.

    addAutoCommitCommand(context, sessionCommands);
    addTruncationCommand(sessionCommands);
    addSessionTrackingCommand(context, sessionCommands);
    addTimeZoneCommand(context, sessionCommands);
    addTransactionIsolationCommand(context, sessionCommands);
    addReadOnlyCommand(context, sessionCommands);
    addCharsetCommand(context, sessionCommands);
    addCustomSessionVariables(sessionCommands);

    return buildFinalQuery(sessionCommands);
  }

  private void addAutoCommitCommand(Context context, List<String> commands) {
    boolean canRelyOnConnectionFlag = isReliableConnectionFlag(context);

    if (isAutoCommitUpdateRequired(context, canRelyOnConnectionFlag)) {
      boolean autoCommitValue = conf.autocommit() == null || conf.autocommit();
      commands.add("autocommit=" + (autoCommitValue ? "1" : "0"));
    }
  }

  private boolean isReliableConnectionFlag(Context context) {
    return context.getVersion().isMariaDBServer()
        && (context.getVersion().versionFixedMajorMinorGreaterOrEqual(10, 4, 33)
            || context.getVersion().versionFixedMajorMinorGreaterOrEqual(10, 5, 24)
            || context.getVersion().versionFixedMajorMinorGreaterOrEqual(10, 6, 17)
            || context.getVersion().versionFixedMajorMinorGreaterOrEqual(10, 11, 7)
            || context.getVersion().versionFixedMajorMinorGreaterOrEqual(11, 0, 5)
            || context.getVersion().versionFixedMajorMinorGreaterOrEqual(11, 1, 4)
            || context.getVersion().versionFixedMajorMinorGreaterOrEqual(11, 2, 3));
  }

  private boolean isAutoCommitUpdateRequired(Context context, boolean canRelyOnConnectionFlag) {
    return (conf.autocommit() == null && (context.getServerStatus() & ServerStatus.AUTOCOMMIT) == 0)
        || (conf.autocommit() != null && !canRelyOnConnectionFlag)
        || (conf.autocommit() != null
            && canRelyOnConnectionFlag
            && ((context.getServerStatus() & ServerStatus.AUTOCOMMIT) > 0) != conf.autocommit());
  }

  private void addTruncationCommand(List<String> commands) {
    if (conf.jdbcCompliantTruncation()) {
      commands.add("sql_mode=CONCAT(@@sql_mode,',STRICT_TRANS_TABLES')");
    }
  }

  private void addSessionTrackingCommand(Context context, List<String> commands) {
    if (!context.hasClientCapability(Capabilities.CLIENT_SESSION_TRACK)) {
      return;
    }
    List<String> tracked = new ArrayList<>(8);
    tracked.add("autocommit");
    tracked.add("character_set_client");
    tracked.add("character_set_connection");
    tracked.add("character_set_results");
    tracked.add("time_zone");
    tracked.add(context.canUseTransactionIsolation() ? "transaction_isolation" : "tx_isolation");
    if (conf.returnMultiValuesGeneratedIds()) {
      tracked.add("auto_increment_increment");
    }
    if (context.getVersion().isMariaDBServer()
        && context.getVersion().versionGreaterOrEqual(11, 3, 0)) {
      tracked.add("redirect_url");
    }

    // The driver sets its own list: anything else only produces notifications it ignores. The
    // one exception is last_gtid, which MaxScale causal_reads adds at backend connection start
    // (MXS-4746) and which must survive; it is kept when the session already tracks it, or
    // tracks everything ('*'). The current value is normalized because MySQL keeps it as typed.
    commands.add(
        "session_track_system_variables=CONCAT('"
            + String.join(",", tracked)
            + "',IF(LOCATE('*',@@session_track_system_variables)>0 OR FIND_IN_SET('last_gtid',"
            + "LOWER(REPLACE(@@session_track_system_variables,' ','')))>0,',last_gtid',''))");
    // the current database is kept from the server's schema change reports (USE ...)
    commands.add("session_track_schema=1");
  }

  private void addTimeZoneCommand(Context context, List<String> commands) {
    if (!Boolean.TRUE.equals(conf.forceConnectionTimeZoneToSession())) {
      return;
    }

    TimeZone connectionTz = context.getConnectionTimeZone();
    ZoneId connectionZoneId = connectionTz.toZoneId();

    if ("SERVER".equalsIgnoreCase(conf.connectionTimeZone())
        && connectionZoneId.normalized().equals(TimeZone.getDefault().toZoneId())) {
      return;
    }

    if (connectionZoneId.getRules().isFixedOffset()) {
      addFixedOffsetTimeZone(connectionZoneId, commands);
    } else {
      commands.add("time_zone='" + connectionZoneId.normalized() + "'");
    }
  }

  private void addFixedOffsetTimeZone(ZoneId connectionZoneId, List<String> commands) {
    ZoneOffset zoneOffset = connectionZoneId.getRules().getOffset(Instant.now());
    if (zoneOffset.getTotalSeconds() == 0) {
      commands.add("time_zone='+00:00'");
    } else {
      commands.add("time_zone='" + zoneOffset.getId() + "'");
    }
  }

  private void addTransactionIsolationCommand(Context context, List<String> commands) {
    if (conf.transactionIsolation() != null) {
      String isolationVariable =
          context.canUseTransactionIsolation() ? "transaction_isolation" : "tx_isolation";
      commands.add(
          "@@session." + isolationVariable + "='" + conf.transactionIsolation().getValue() + "'");
    }
  }

  private void addReadOnlyCommand(Context context, List<String> commands) {
    if (hostAddress != null
        && !hostAddress.primary
        && context.getVersion().versionGreaterOrEqual(5, 6, 5)) {
      String readOnlyVariable =
          context.canUseTransactionIsolation() ? "transaction_read_only" : "tx_read_only";
      commands.add("@@session." + readOnlyVariable + "=1");
    }
  }

  private void addCharsetCommand(Context context, List<String> commands) {
    if (!isDefaultCharsetSufficient(context)) {
      StringBuilder charsetCommand = new StringBuilder("NAMES utf8mb4");
      if (conf.connectionCollation() != null) {
        charsetCommand.append(" COLLATE ").append(conf.connectionCollation());
      }
      commands.add(charsetCommand.toString());
    }
  }

  private boolean isDefaultCharsetSufficient(Context context) {
    return context.getCharset() != null
        && "utf8mb4".equals(context.getCharset())
        && conf.connectionCollation() == null;
  }

  private void addCustomSessionVariables(List<String> commands) {
    if (conf.sessionVariables() != null) {
      commands.add(Security.parseSessionVariables(conf.sessionVariables()));
    }
  }

  private String buildFinalQuery(List<String> commands) {
    return commands.isEmpty() ? null : "set " + String.join(",", commands);
  }

  public void setReadOnly(boolean readOnly) throws SQLException {
    if (closed) {
      throw new SQLNonTransientConnectionException("Connection is closed", "08000", 1220);
    }

    if (conf.readOnlyPropagatesToServer()
        && context.getVersion().versionGreaterOrEqual(5, 6, 5)
        && context.isServerReadOnly() != readOnly) {
      execute(
          new QueryPacket(
              readOnly
                  ? "SET SESSION TRANSACTION READ ONLY"
                  : "SET SESSION TRANSACTION READ WRITE"),
          true);
      context.setServerReadOnly(readOnly);
    }
  }

  /**
   * Send client message to server
   *
   * @param message client message
   * @return number of command send
   * @throws SQLException if socket error occurs
   */
  public int sendQuery(ClientMessage message) throws SQLException {
    checkNotClosed();
    try {
      if (logger.isDebugEnabled() && message.description() != null) {
        logger.debug("execute query: {}", message.description());
      }
      return message.encode(writer, context);
    } catch (MaxAllowedPacketException maxException) {
      if (maxException.isMustReconnect()) {
        destroySocket();
        throw exceptionFactory
            .withSql(message.description())
            .create(
                "Packet too big for current server max_allowed_packet value",
                "08000",
                maxException);
      }
      throw exceptionFactory
          .withSql(message.description())
          .create(
              "Packet too big for current server max_allowed_packet value", "HZ000", maxException);
    } catch (IOException ioException) {
      destroySocket();
      throw exceptionFactory
          .withSql(message.description())
          .create("Socket error", "08000", ioException);
    }
  }

  public List<Completion> execute(ClientMessage message, boolean canRedo) throws SQLException {
    return execute(
        message,
        null,
        0,
        0L,
        ResultSet.CONCUR_READ_ONLY,
        ResultSet.TYPE_FORWARD_ONLY,
        false,
        canRedo);
  }

  public List<Completion> execute(
      ClientMessage message, org.mariadb.jdbc.Statement stmt, boolean canRedo) throws SQLException {
    return execute(
        message,
        stmt,
        0,
        0L,
        ResultSet.CONCUR_READ_ONLY,
        ResultSet.TYPE_FORWARD_ONLY,
        false,
        canRedo);
  }

  public List<Completion> executePipeline(
      ClientMessage[] messages,
      org.mariadb.jdbc.Statement stmt,
      int fetchSize,
      long maxRows,
      int resultSetConcurrency,
      int resultSetType,
      boolean closeOnCompletion,
      boolean canRedo)
      throws SQLException {
    List<Completion> results = new ArrayList<>(messages.length); // one result per message
    int perMsgCounter = 0;
    int readCounter = 0;
    int[] responseMsg = new int[messages.length];
    try {
      if (disablePipeline) {
        for (readCounter = 0; readCounter < messages.length; readCounter++) {
          results.addAll(
              execute(
                  messages[readCounter],
                  stmt,
                  fetchSize,
                  maxRows,
                  resultSetConcurrency,
                  resultSetType,
                  closeOnCompletion,
                  canRedo));
        }
      } else {
        for (int i = 0; i < messages.length; i++) {
          responseMsg[i] = sendQuery(messages[i]);
        }
        while (readCounter < messages.length) {
          readCounter++;
          for (perMsgCounter = 0; perMsgCounter < responseMsg[readCounter - 1]; perMsgCounter++) {
            results.addAll(
                readResponse(
                    stmt,
                    messages[readCounter - 1],
                    fetchSize,
                    maxRows,
                    resultSetConcurrency,
                    resultSetType,
                    closeOnCompletion));
          }
        }
      }
      return results;
    } catch (SQLException sqlException) {
      if (!closed) {
        results.add(null);
        // read remaining results
        perMsgCounter++;
        for (; readCounter > 0 && perMsgCounter < responseMsg[readCounter - 1]; perMsgCounter++) {
          try {
            results.addAll(
                readResponse(
                    stmt,
                    messages[readCounter - 1],
                    fetchSize,
                    maxRows,
                    resultSetConcurrency,
                    resultSetType,
                    closeOnCompletion));
          } catch (SQLException e) {
            // eat
          }
        }

        for (int i = readCounter; i < messages.length; i++) {
          for (int j = 0; j < responseMsg[i]; j++) {
            try {
              results.addAll(
                  readResponse(
                      stmt,
                      messages[i],
                      fetchSize,
                      maxRows,
                      resultSetConcurrency,
                      resultSetType,
                      closeOnCompletion));
            } catch (SQLException e) {
              results.add(null);
            }
          }
        }

        // prepare associated to PrepareStatement need to be uncached
        for (Completion result : results) {
          if (result instanceof PrepareResultPacket packet
              && stmt instanceof ServerPreparedStatement statement) {
            try {
              packet.decrementUse(this, statement);
            } catch (SQLException e) {
              // eat
            }
          }
        }
      }

      int batchUpdateLength = 0;
      for (ClientMessage message : messages) {
        batchUpdateLength += message.batchUpdateLength();
      }
      throw exceptionFactory.createBatchUpdate(
          results, batchUpdateLength, responseMsg, sqlException);
    }
  }

  public List<Completion> execute(
      ClientMessage message,
      org.mariadb.jdbc.Statement stmt,
      int fetchSize,
      long maxRows,
      int resultSetConcurrency,
      int resultSetType,
      boolean closeOnCompletion,
      boolean canRedo)
      throws SQLException {
    int nbResp = sendQuery(message);
    if (nbResp == 1) {
      return readResponse(
          stmt,
          message,
          fetchSize,
          maxRows,
          resultSetConcurrency,
          resultSetType,
          closeOnCompletion);
    } else {
      if (streamStmt != null) {
        streamStmt.fetchRemaining();
        streamStmt = null;
      }
      List<Completion> completions = new ArrayList<>(1); // typically single completion
      try {
        while (nbResp-- > 0) {
          readResults(
              stmt,
              message,
              completions,
              fetchSize,
              maxRows,
              resultSetConcurrency,
              resultSetType,
              closeOnCompletion);
        }
        return completions;
      } catch (SQLException e) {
        while (nbResp-- > 0) {
          try {
            readResults(
                stmt,
                message,
                completions,
                fetchSize,
                maxRows,
                resultSetConcurrency,
                resultSetType,
                closeOnCompletion);
          } catch (SQLException ee) {
            // eat
          }
        }
        throw e;
      }
    }
  }

  /**
   * Read server responses for a client message
   *
   * @param stmt statement that issue the message
   * @param message client message sent
   * @param fetchSize fetch size
   * @param maxRows maximum number of rows
   * @param resultSetConcurrency concurrency
   * @param resultSetType result-set type
   * @param closeOnCompletion close statement on resultset completion
   * @return list of result
   * @throws SQLException if any error occurs
   */
  public List<Completion> readResponse(
      org.mariadb.jdbc.Statement stmt,
      ClientMessage message,
      int fetchSize,
      long maxRows,
      int resultSetConcurrency,
      int resultSetType,
      boolean closeOnCompletion)
      throws SQLException {
    checkNotClosed();
    if (streamStmt != null) {
      streamStmt.fetchRemaining();
      streamStmt = null;
    }
    List<Completion> completions = new ArrayList<>(1); // single message execution
    readResults(
        stmt,
        message,
        completions,
        fetchSize,
        maxRows,
        resultSetConcurrency,
        resultSetType,
        closeOnCompletion);
    return completions;
  }

  /**
   * Read server response
   *
   * @param message client message that was sent
   * @throws SQLException if any error occurs
   */
  public void readResponse(ClientMessage message) throws SQLException {
    checkNotClosed();
    if (streamStmt != null) {
      streamStmt.fetchRemaining();
      streamStmt = null;
    }
    List<Completion> completions = new ArrayList<>(1); // single message execution
    readResults(
        null,
        message,
        completions,
        0,
        0L,
        ResultSet.CONCUR_READ_ONLY,
        ResultSet.TYPE_FORWARD_ONLY,
        false);
  }

  public void closePrepare(Prepare prepare) throws SQLException {
    checkNotClosed();
    try {
      new ClosePreparePacket(prepare.getStatementId()).encode(writer, context);
    } catch (IOException ioException) {
      destroySocket();
      throw exceptionFactory.create(
          "Socket error during post connection queries: " + ioException.getMessage(),
          "08000",
          ioException);
    }
  }

  public void readStreamingResults(
      List<Completion> completions,
      int fetchSize,
      long maxRows,
      int resultSetConcurrency,
      int resultSetType,
      boolean closeOnCompletion)
      throws SQLException {
    if (streamStmt != null) {
      readResults(
          streamStmt,
          streamMsg,
          completions,
          fetchSize,
          maxRows,
          resultSetConcurrency,
          resultSetType,
          closeOnCompletion);
    }
  }

  private void readResults(
      org.mariadb.jdbc.Statement stmt,
      ClientMessage message,
      List<Completion> completions,
      int fetchSize,
      long maxRows,
      int resultSetConcurrency,
      int resultSetType,
      boolean closeOnCompletion)
      throws SQLException {
    completions.add(
        readPacket(
            stmt,
            message,
            fetchSize,
            maxRows,
            resultSetConcurrency,
            resultSetType,
            closeOnCompletion));

    while ((context.getServerStatus() & ServerStatus.MORE_RESULTS_EXISTS) > 0) {
      completions.add(
          readPacket(
              stmt,
              message,
              fetchSize,
              maxRows,
              resultSetConcurrency,
              resultSetType,
              closeOnCompletion));
    }
  }

  /**
   * Read a MySQL packet from socket
   *
   * @param message client message issuing the result
   * @return a mysql result
   * @throws SQLException if any error occurs
   */
  public Completion readPacket(ClientMessage message) throws SQLException {
    return readPacket(
        null, message, 0, 0L, ResultSet.CONCUR_READ_ONLY, ResultSet.TYPE_FORWARD_ONLY, false);
  }

  /**
   * Read server response packet.
   *
   * @see <a href="https://mariadb.com/kb/en/mariadb/4-server-response-packets/">server response
   *     packets</a>
   * @param stmt current statement (null if internal)
   * @param message current message
   * @param fetchSize default fetch size
   * @param maxRows maximum row number
   * @param resultSetConcurrency concurrency
   * @param resultSetType type
   * @param closeOnCompletion must resultset close statement on completion
   * @return Completion
   * @throws SQLException if any exception
   */
  public Completion readPacket(
      org.mariadb.jdbc.Statement stmt,
      ClientMessage message,
      int fetchSize,
      long maxRows,
      int resultSetConcurrency,
      int resultSetType,
      boolean closeOnCompletion)
      throws SQLException {
    try {
      boolean traceEnable = logger.isTraceEnabled();
      Completion completion =
          message.readPacket(
              stmt,
              fetchSize,
              maxRows,
              resultSetConcurrency,
              resultSetType,
              closeOnCompletion,
              reader,
              writer,
              context,
              exceptionFactory,
              lock,
              traceEnable,
              message,
              redirectConsumer);
      if (completion instanceof Result result && result.streaming() && !result.loaded()) {
        streamStmt = stmt;
        streamMsg = message;
      }
      return completion;
    } catch (SocketTimeoutException ste) {
      destroySocket();
      throw exceptionFactory
          .withSql(message.description())
          .create("Socket timout error", "08000", ste);
    } catch (IOException ioException) {
      destroySocket();
      throw exceptionFactory
          .withSql(message.description())
          .create("Socket error", "08000", ioException);
    } catch (IllegalArgumentException | IndexOutOfBoundsException malformedException) {
      // malformed server packet : stream state is unknown, connection cannot be used anymore
      destroySocket();
      throw exceptionFactory
          .withSql(message.description())
          .create(
              "Malformed server packet (" + malformedException + ")", "08000", malformedException);
    }
  }

  /**
   * Throw an exception if client is closed
   *
   * @throws SQLException if closed
   */
  protected void checkNotClosed() throws SQLException {
    if (closed) {
      throw exceptionFactory.create("Connection is closed", "08000", 1220);
    }
  }

  private void closeSocket() {
    try {
      try {
        // After COM_QUIT the server closes its side: wait briefly for that, consuming whatever is
        // left, so that no unread data remains (the close is a FIN, not a RST) and the server's
        // FIN comes first (the client is the passive side of the TCP close and takes no TIME_WAIT).
        // The socket is the SSLSocket when TLS is enabled, so this drains at the TLS level, and the
        // close below then sends the close_notify alert on an output that is still open
        long maxCurrentMillis = System.currentTimeMillis() + 10;
        socket.setSoTimeout(3);
        InputStream is = socket.getInputStream();
        //noinspection StatementWithEmptyBody
        while (is.read() != -1 && System.currentTimeMillis() < maxCurrentMillis) {
          // read byte
        }
      } catch (Throwable t) {
        // eat exception
      }
      writer.close();
      reader.close();
    } catch (IOException e) {
      // eat
    } finally {
      try {
        socket.close();
      } catch (IOException e) {
        // socket closed, if any error, so not throwing error
      }
    }
  }

  public boolean isClosed() {
    return closed;
  }

  public Context getContext() {
    return context;
  }

  public void abort(Executor executor) throws SQLException {

    if (executor == null) {
      throw exceptionFactory.create("Cannot abort the connection: null executor passed");
    }

    //    fireConnectionClosed(new ConnectionEvent(this));
    boolean lockStatus = lock.tryLock();

    if (!this.closed) {
      this.closed = true;
      logger.debug("aborting connection {}", context.getThreadId());
      if (!lockStatus) {
        // lock not available : query is running
        // force end by executing an KILL connection
        try (StandardClient cli = new StandardClient(conf, hostAddress, new ClosableLock(), true)) {
          cli.execute(new QueryPacket("KILL " + context.getThreadId()), false);
        } catch (SQLException e) {
          // eat
        }
      } else {
        try {
          QuitPacket.INSTANCE.encode(writer, context);
        } catch (IOException e) {
          // eat
        }
      }
      if (streamStmt != null) {
        streamStmt.abort();
      }
      closeSocket();
    }

    if (lockStatus) {
      lock.unlock();
    }
  }

  public int getSocketTimeout() {
    return this.socketTimeout;
  }

  public void setSocketTimeout(int milliseconds) throws SQLException {
    try {
      socketTimeout = milliseconds;
      socket.setSoTimeout(milliseconds);
    } catch (SocketException se) {
      throw exceptionFactory.create("Cannot set the network timeout", "42000", se);
    }
  }

  public void close() {
    boolean locked = lock.tryLock();

    if (!this.closed) {
      this.closed = true;
      try {
        QuitPacket.INSTANCE.encode(writer, context);
      } catch (IOException e) {
        // eat
      }
      closeSocket();
    }

    if (locked) {
      lock.unlock();
    }
  }

  public String getSocketIp() {
    return this.socket.getInetAddress() == null
        ? null
        : this.socket.getInetAddress().getHostAddress();
  }

  public boolean isPrimary() {
    return hostAddress.primary;
  }

  public ExceptionFactory getExceptionFactory() {
    return exceptionFactory;
  }

  public HostAddress getHostAddress() {
    return hostAddress;
  }

  public void reset() {
    context.resetStateFlag();
    context.resetPrepareCache();
  }
}
