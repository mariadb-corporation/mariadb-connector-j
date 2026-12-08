// SPDX-License-Identifier: LGPL-2.1-or-later
// Copyright (c) 2012-2014 Monty Program Ab
// Copyright (c) 2015-2026 MariaDB plc
package org.mariadb.jdbc.integration.util;

import org.mariadb.jdbc.plugin.Credential;
import org.mariadb.jdbc.plugin.CredentialPlugin;

/**
 * Test credential plugin whose credential can be changed between two connections of the same
 * Configuration object, as a plugin that gives temporary credentials does.
 */
public class SwitchCredentialPlugin implements CredentialPlugin {

  /** Credential of the next connections. */
  public static volatile Credential credential;

  @Override
  public String type() {
    return "SWITCHTEST";
  }

  @Override
  public Credential get() {
    return credential;
  }
}
