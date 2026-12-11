// This file is part of the ArmoniK project
// 
// Copyright (C) ANEO, 2021-2026. All rights reserved.
// 
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published
// by the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
// 
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY, without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
// 
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <http://www.gnu.org/licenses/>.

using System;
using System.Collections.Generic;
using System.Data;
using System.Diagnostics;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;

using ArmoniK.Core.Adapters.PostgreSQL.Common;
using ArmoniK.Core.Base.DataStructures;
using ArmoniK.Core.Common.Exceptions;
using ArmoniK.Core.Common.Storage;

using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging;

using Npgsql;

using NpgsqlTypes;

namespace ArmoniK.Core.Adapters.PostgreSQL;

/// <inheritdoc />
/// <remarks>
///   A change is written in one transaction holding the lock of the state row, so that changes are serialized and each
///   is kept whole or not at all; the grants and sets are read in one transaction as well
/// </remarks>
public class AuthorizationTable : IAuthorizationTable
{
  private readonly ActivitySource              activitySource_;
  private readonly NpgsqlConnectionProvider    connectionProvider_;
  private readonly ILogger<AuthorizationTable> logger_;
  private          bool                        isInitialized_;

  /// <summary>
  ///   Creates a new AuthorizationTable
  /// </summary>
  public AuthorizationTable(NpgsqlConnectionProvider    connectionProvider,
                            ActivitySource              activitySource,
                            ILogger<AuthorizationTable> logger)
  {
    connectionProvider_ = connectionProvider;
    activitySource_     = activitySource;
    logger_             = logger;
  }

  /// <inheritdoc />
  public async Task<HealthCheckResult> Check(HealthCheckTag tag)
    => isInitialized_
         ? await connectionProvider_.Check(tag)
                                    .ConfigureAwait(false)
         : HealthCheckResult.Unhealthy($"{nameof(AuthorizationTable)} is not initialized");

  /// <inheritdoc />
  public async Task Init(CancellationToken cancellationToken)
  {
    await connectionProvider_.Init(cancellationToken)
                             .ConfigureAwait(false);
    isInitialized_ = true;
  }

  /// <inheritdoc />
  public async IAsyncEnumerable<GrantData> ListGrantsAsync([EnumeratorCancellation] CancellationToken cancellationToken = default)
  {
    using var activity = activitySource_.StartActivity();
    await using var connection = await connectionProvider_.GetConnectionAsync(cancellationToken)
                                                          .ConfigureAwait(false);
    await foreach (var grant in ReadGrantsAsync(connection,
                                                cancellationToken)
                     .ConfigureAwait(false))
    {
      yield return grant;
    }
  }

  /// <inheritdoc />
  public async IAsyncEnumerable<PermissionSetData> ListPermissionSetsAsync([EnumeratorCancellation] CancellationToken cancellationToken = default)
  {
    using var activity = activitySource_.StartActivity();
    await using var connection = await connectionProvider_.GetConnectionAsync(cancellationToken)
                                                          .ConfigureAwait(false);
    await foreach (var set in ReadPermissionSetsAsync(connection,
                                                      "SELECT * FROM permission_sets",
                                                      null,
                                                      cancellationToken)
                     .ConfigureAwait(false))
    {
      yield return set;
    }
  }

  /// <inheritdoc />
  public async Task<PermissionSetData?> GetPermissionSetVersionAsync(string            name,
                                                                     int               version,
                                                                     CancellationToken cancellationToken = default)
  {
    using var activity = activitySource_.StartActivity();
    await using var connection = await connectionProvider_.GetConnectionAsync(cancellationToken)
                                                          .ConfigureAwait(false);
    return await GetPermissionSetVersionAsync(connection,
                                              name,
                                              version,
                                              cancellationToken)
             .ConfigureAwait(false);
  }

  /// <inheritdoc />
  public async Task<int> GetLatestPermissionSetVersionAsync(string            name,
                                                            CancellationToken cancellationToken = default)
  {
    using var activity = activitySource_.StartActivity();
    await using var connection = await connectionProvider_.GetConnectionAsync(cancellationToken)
                                                          .ConfigureAwait(false);
    await using var cmd = connection.CreateCommand();
    cmd.CommandText = "SELECT COALESCE(MAX(version), 0) FROM permission_set_versions WHERE name = @name";
    cmd.Parameters.AddWithValue("name",
                                name);
    return (int)(await cmd.ExecuteScalarAsync(cancellationToken)
                          .ConfigureAwait(false))!;
  }

  /// <inheritdoc />
  public async Task<int> GetConfigRevisionAsync(CancellationToken cancellationToken = default)
  {
    using var activity = activitySource_.StartActivity();
    await using var connection = await connectionProvider_.GetConnectionAsync(cancellationToken)
                                                          .ConfigureAwait(false);
    await using var cmd = connection.CreateCommand();
    cmd.CommandText = "SELECT revision FROM authorization_state WHERE id = 0";

    return await cmd.ExecuteScalarAsync(cancellationToken)
                    .ConfigureAwait(false) is int revision
             ? revision
             : 0;
  }

  /// <inheritdoc />
  public async Task<long> GetGenerationAsync(CancellationToken cancellationToken = default)
  {
    using var activity = activitySource_.StartActivity();
    await using var connection = await connectionProvider_.GetConnectionAsync(cancellationToken)
                                                          .ConfigureAwait(false);
    return await GetGenerationAsync(connection,
                                    cancellationToken)
             .ConfigureAwait(false);
  }

  /// <inheritdoc />
  public async Task<AuthorizationSnapshot> ReadAsync(CancellationToken cancellationToken = default)
  {
    using var activity = activitySource_.StartActivity();
    await using var connection = await connectionProvider_.GetConnectionAsync(cancellationToken)
                                                          .ConfigureAwait(false);
    // One snapshot of the database for the three reads, so that no change is read partly
    await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.RepeatableRead,
                                                                         cancellationToken)
                                                  .ConfigureAwait(false);
    var generation = await GetGenerationAsync(connection,
                                              cancellationToken)
                       .ConfigureAwait(false);
    var sets = await ReadPermissionSetsAsync(connection,
                                             "SELECT * FROM permission_sets",
                                             null,
                                             cancellationToken)
                     .ToListAsync(cancellationToken)
                     .ConfigureAwait(false);
    var grants = await ReadGrantsAsync(connection,
                                       cancellationToken)
                       .ToListAsync(cancellationToken)
                       .ConfigureAwait(false);
    await transaction.CommitAsync(cancellationToken)
                     .ConfigureAwait(false);

    return new AuthorizationSnapshot(generation,
                                     sets,
                                     grants);
  }

  /// <inheritdoc />
  public async Task<long?> ApplyAsync(AuthorizationChange change,
                                      CancellationToken   cancellationToken = default)
  {
    using var activity = activitySource_.StartActivity();
    await using var connection = await connectionProvider_.GetConnectionAsync(cancellationToken)
                                                          .ConfigureAwait(false);
    // Rolled back unless committed, so that a change that fails leaves nothing written
    await using var transaction = await connection.BeginTransactionAsync(cancellationToken)
                                                  .ConfigureAwait(false);

    await ExecuteAsync(connection,
                       "INSERT INTO authorization_state (id) VALUES (0) ON CONFLICT (id) DO NOTHING",
                       null,
                       cancellationToken)
      .ConfigureAwait(false);

    // Locked until the transaction ends: a change written meanwhile by another replica is waited for, then seen
    await using (var cmd = connection.CreateCommand())
    {
      cmd.CommandText = "SELECT revision FROM authorization_state WHERE id = 0 FOR UPDATE";
      if ((int)(await cmd.ExecuteScalarAsync(cancellationToken)
                         .ConfigureAwait(false))! > change.Revision)
      {
        return null;
      }
    }

    if (change.GrantDeletions.Count != 0)
    {
      await ExecuteAsync(connection,
                         "DELETE FROM grants WHERE grant_id = ANY(@ids)",
                         cmd => cmd.Parameters.AddWithValue("ids",
                                                            change.GrantDeletions.ToArray()),
                         cancellationToken)
        .ConfigureAwait(false);
    }

    foreach (var set in change.SetChanges)
    {
      await SetPermissionSetAsync(connection,
                                  set,
                                  cancellationToken)
        .ConfigureAwait(false);
    }

    if (change.SetDeletions.Count != 0)
    {
      await ExecuteAsync(connection,
                         "DELETE FROM permission_sets WHERE name = ANY(@names)",
                         cmd => cmd.Parameters.AddWithValue("names",
                                                            change.SetDeletions.ToArray()),
                         cancellationToken)
        .ConfigureAwait(false);
    }

    foreach (var grant in change.GrantCreations)
    {
      await ExecuteAsync(connection,
                         @"
INSERT INTO grants (grant_id, principal, permission_set, condition, origin, creation_date)
VALUES (@grant_id, @principal, @permission_set, @condition, @origin, @creation_date)
ON CONFLICT (grant_id) DO UPDATE SET principal = EXCLUDED.principal, permission_set = EXCLUDED.permission_set,
    condition = EXCLUDED.condition, origin = EXCLUDED.origin, creation_date = EXCLUDED.creation_date",
                         cmd =>
                         {
                           cmd.Parameters.AddWithValue("grant_id",
                                                       grant.GrantId);
                           cmd.Parameters.AddWithValue("principal",
                                                       grant.Principal);
                           cmd.Parameters.AddWithValue("permission_set",
                                                       grant.PermissionSet);
                           cmd.Parameters.AddWithValue("condition",
                                                       NpgsqlDbType.Text,
                                                       (object?)grant.Condition ?? DBNull.Value);
                           cmd.Parameters.AddWithValue("origin",
                                                       (int)grant.Origin);
                           cmd.Parameters.AddWithValue("creation_date",
                                                       grant.CreationDate);
                         },
                         cancellationToken)
        .ConfigureAwait(false);
    }

    long generation;
    await using (var cmd = connection.CreateCommand())
    {
      cmd.CommandText = "UPDATE authorization_state SET revision = @revision, generation = generation + 1 WHERE id = 0 RETURNING generation";
      cmd.Parameters.AddWithValue("revision",
                                  change.Revision);
      generation = (long)(await cmd.ExecuteScalarAsync(cancellationToken)
                                   .ConfigureAwait(false))!;
    }

    await transaction.CommitAsync(cancellationToken)
                     .ConfigureAwait(false);
    return generation;
  }

  private static async Task SetPermissionSetAsync(NpgsqlConnection  connection,
                                                  PermissionSetData permissionSet,
                                                  CancellationToken cancellationToken)
  {
    // A stored version is never rewritten: written again only with the same content
    await using (var version = connection.CreateCommand())
    {
      version.CommandText = @"
INSERT INTO permission_set_versions (name, version, permissions, origin)
VALUES (@name, @version, @permissions, @origin)
ON CONFLICT (name, version) DO NOTHING";
      AddParameters(version,
                    permissionSet);
      if (await version.ExecuteNonQueryAsync(cancellationToken)
                       .ConfigureAwait(false) == 0)
      {
        var stored = await GetPermissionSetVersionAsync(connection,
                                                        permissionSet.Name,
                                                        permissionSet.Version,
                                                        cancellationToken)
                       .ConfigureAwait(false);
        if (stored is null || !stored.SameAs(permissionSet))
        {
          throw new PermissionSetVersionAlreadyExistsException($"Permission set {permissionSet.Name}@{permissionSet.Version} is already stored with other permissions");
        }
      }
    }

    await using var current = connection.CreateCommand();
    current.CommandText = @"
INSERT INTO permission_sets (name, version, permissions, origin)
VALUES (@name, @version, @permissions, @origin)
ON CONFLICT (name) DO UPDATE SET version = EXCLUDED.version, permissions = EXCLUDED.permissions, origin = EXCLUDED.origin";
    AddParameters(current,
                  permissionSet);
    await current.ExecuteNonQueryAsync(cancellationToken)
                 .ConfigureAwait(false);
  }

  private static async Task<PermissionSetData?> GetPermissionSetVersionAsync(NpgsqlConnection  connection,
                                                                             string            name,
                                                                             int               version,
                                                                             CancellationToken cancellationToken)
  {
    await foreach (var set in ReadPermissionSetsAsync(connection,
                                                      "SELECT * FROM permission_set_versions WHERE name = @name AND version = @version",
                                                      cmd =>
                                                      {
                                                        cmd.Parameters.AddWithValue("name",
                                                                                    name);
                                                        cmd.Parameters.AddWithValue("version",
                                                                                    version);
                                                      },
                                                      cancellationToken)
                     .ConfigureAwait(false))
    {
      return set;
    }

    return null;
  }

  private static async Task<long> GetGenerationAsync(NpgsqlConnection  connection,
                                                     CancellationToken cancellationToken)
  {
    await using var cmd = connection.CreateCommand();
    cmd.CommandText = "SELECT generation FROM authorization_state WHERE id = 0";

    return await cmd.ExecuteScalarAsync(cancellationToken)
                    .ConfigureAwait(false) is long generation
             ? generation
             : 0;
  }

  private static void AddParameters(NpgsqlCommand     cmd,
                                    PermissionSetData permissionSet)
  {
    cmd.Parameters.AddWithValue("name",
                                permissionSet.Name);
    cmd.Parameters.AddWithValue("version",
                                permissionSet.Version);
    cmd.Parameters.AddWithValue("permissions",
                                NpgsqlDbType.Array | NpgsqlDbType.Text,
                                permissionSet.Permissions.ToArray());
    cmd.Parameters.AddWithValue("origin",
                                (int)permissionSet.Origin);
  }

  private static async Task ExecuteAsync(NpgsqlConnection       connection,
                                         string                 sql,
                                         Action<NpgsqlCommand>? parameters,
                                         CancellationToken      cancellationToken)
  {
    await using var cmd = connection.CreateCommand();
    cmd.CommandText = sql;
    parameters?.Invoke(cmd);
    await cmd.ExecuteNonQueryAsync(cancellationToken)
             .ConfigureAwait(false);
  }

  private static async IAsyncEnumerable<GrantData> ReadGrantsAsync(NpgsqlConnection                           connection,
                                                                   [EnumeratorCancellation] CancellationToken cancellationToken)
  {
    await using var cmd = connection.CreateCommand();
    cmd.CommandText = "SELECT * FROM grants";

    await using var reader = await cmd.ExecuteReaderAsync(cancellationToken)
                                      .ConfigureAwait(false);
    while (await reader.ReadAsync(cancellationToken)
                       .ConfigureAwait(false))
    {
      yield return RowMapper.MapToGrantData(reader);
    }
  }

  private static async IAsyncEnumerable<PermissionSetData> ReadPermissionSetsAsync(NpgsqlConnection                           connection,
                                                                                   string                                     sql,
                                                                                   Action<NpgsqlCommand>?                     parameters,
                                                                                   [EnumeratorCancellation] CancellationToken cancellationToken)
  {
    await using var cmd = connection.CreateCommand();
    cmd.CommandText = sql;
    parameters?.Invoke(cmd);

    await using var reader = await cmd.ExecuteReaderAsync(cancellationToken)
                                      .ConfigureAwait(false);
    while (await reader.ReadAsync(cancellationToken)
                       .ConfigureAwait(false))
    {
      yield return RowMapper.MapToPermissionSetData(reader);
    }
  }
}
