// SPDX-License-Identifier: LGPL-2.1-or-later
// Copyright (c) 2012-2014 Monty Program Ab
// Copyright (c) 2015-2026 MariaDB plc
package org.mariadb.jdbc.plugin.authentication.standard;

import org.mariadb.jdbc.Configuration;
import org.mariadb.jdbc.HostAddress;
import org.mariadb.jdbc.plugin.AuthenticationPlugin;
import org.mariadb.jdbc.plugin.AuthenticationPluginFactory;
import org.mariadb.jdbc.plugin.Credential;

/** Parsec password plugin */
public class ParsecPasswordPluginFactory implements AuthenticationPluginFactory {

  @Override
  public String type() {
    return "parsec";
  }

  /**
   * Initialization.
   *
   * @param authenticationData authentication data (password/token)
   * @param seed server provided seed
   * @param conf Connection string options
   * @param hostAddress host information
   */
  public AuthenticationPlugin initialize(
      String authenticationData, byte[] seed, Configuration conf, HostAddress hostAddress) {
    return new ParsecPasswordPlugin(authenticationData, seed);
  }

  /**
   * Initialization, the account being known: its derived key is kept for the next connections.
   *
   * @param credential account credential
   * @param seed server provided seed
   * @param conf Connection string options
   * @param hostAddress host information
   */
  @Override
  public AuthenticationPlugin initialize(
      Credential credential, byte[] seed, Configuration conf, HostAddress hostAddress) {
    return new ParsecPasswordPlugin(credential, seed, hostAddress);
  }
}
