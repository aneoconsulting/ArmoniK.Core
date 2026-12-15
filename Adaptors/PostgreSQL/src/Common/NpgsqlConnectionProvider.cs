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
using System.Linq;
using System.Reflection;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

using ArmoniK.Core.Base;
using ArmoniK.Core.Base.DataStructures;
using ArmoniK.Core.Common.Injection.Options.Database;
using ArmoniK.Core.Utils;

using DbUp;
using DbUp.Engine;
using DbUp.Postgresql;

using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging;

using Npgsql;
using Npgsql.Replication;

using NpgsqlTypes;

namespace ArmoniK.Core.Adapters.PostgreSQL.Common;

/// <summary>
///   Provides NpgsqlDataSource management, schema initialization, and health check
/// </summary>
public class NpgsqlConnectionProvider : IInitializable, IDisposable, IAsyncDisposable
{
  private readonly InitDatabase initDatabase_;

  private readonly SemaphoreSlim initSemaphore_ = new(1,
                                                      1);

  private readonly ILogger<NpgsqlConnectionProvider> logger_;
  private readonly Options.PostgreSQL                options_;
  private volatile bool                              isInitialized_;

#pragma warning disable CS0618 // Type or member is obsolete
  static NpgsqlConnectionProvider()
    => AppContext.SetSwitch("Npgsql.EnableLegacyTimestampBehavior",
                            true);
#pragma warning restore CS0618

  /// <summary>
  ///   Creates a new NpgsqlConnectionProvider
  /// </summary>
  /// <param name="options">PostgreSQL connection options</param>
  /// <param name="initDatabase">Data to seed during initialization</param>
  /// <param name="logger">Logger</param>
  public NpgsqlConnectionProvider(Options.PostgreSQL                options,
                                  InitDatabase                      initDatabase,
                                  ILogger<NpgsqlConnectionProvider> logger)
  {
    options_      = options;
    initDatabase_ = initDatabase;
    logger_       = logger;

    var connectionString = BuildConnectionString(options);
    var builder          = new NpgsqlDataSourceBuilder(connectionString);

    if (options.Ssl)
    {
      if (string.IsNullOrEmpty(options.CAFile))
      {
        throw new ArgumentOutOfRangeException(nameof(options),
                                              $"{nameof(Options.PostgreSQL.CAFile)} is required when {nameof(Options.PostgreSQL.Ssl)} is enabled.");
      }

      // Same validation as the other adaptors: the server certificate must be issued by CAFile,
      // without relying on the system store, which is missing in chiseled images.
      var validationCallback = CertificateValidator.CreateCallback(options.CAFile,
                                                                   options.AllowInsecureTls,
                                                                   logger);
      builder.UseSslClientAuthenticationOptionsCallback(sslOptions => sslOptions.RemoteCertificateValidationCallback = validationCallback);
    }

    DataSource = builder.Build();
  }

  /// <summary>
  ///   The Npgsql data source (connection pool)
  /// </summary>
  public NpgsqlDataSource DataSource { get; }

  /// <summary>
  ///   How long an idle WAL replication connection is kept open, see
  ///   <see cref="Options.PostgreSQL.ReplicationIdleTimeout" />
  /// </summary>
  internal TimeSpan ReplicationIdleTimeout
    => options_.ReplicationIdleTimeout;

  /// <inheritdoc />
  public async ValueTask DisposeAsync()
  {
    initSemaphore_.Dispose();
    await DataSource.DisposeAsync()
                    .ConfigureAwait(false);
  }

  /// <inheritdoc />
  public void Dispose()
  {
    initSemaphore_.Dispose();
    DataSource.Dispose();
  }

  /// <inheritdoc />
  public async Task Init(CancellationToken cancellationToken)
  {
    // Every table and watcher calls Init on this shared provider: initialize once.
    if (isInitialized_)
    {
      return;
    }

    await initSemaphore_.WaitAsync(cancellationToken)
                        .ConfigureAwait(false);
    try
    {
      if (isInitialized_)
      {
        return;
      }

      for (var attempt = 1;; attempt++)
      {
        try
        {
          await InitializeDatabase(cancellationToken)
            .ConfigureAwait(false);
          break;
        }
        // Retry only while the database is not reachable yet; a missing database or a refused
        // authentication will not fix itself.
        catch (NpgsqlException ex) when (ex.IsTransient && attempt < options_.MaxRetries)
        {
          logger_.LogWarning(ex,
                             "PostgreSQL is not reachable, retrying the initialization ({Attempt}/{MaxRetries})",
                             attempt,
                             options_.MaxRetries);
          await Task.Delay(TimeSpan.FromSeconds(attempt),
                           cancellationToken)
                    .ConfigureAwait(false);
        }
        // With InitServices:InitDatabase disabled, another process migrates the schema: wait for it.
        catch (SchemaNotUpToDateException ex) when (attempt < options_.MaxRetries)
        {
          logger_.LogWarning(ex,
                             "PostgreSQL schema is not up to date yet, retrying the initialization ({Attempt}/{MaxRetries})",
                             attempt,
                             options_.MaxRetries);
          await Task.Delay(TimeSpan.FromSeconds(attempt),
                           cancellationToken)
                    .ConfigureAwait(false);
        }
      }

      isInitialized_ = true;
    }
    finally
    {
      initSemaphore_.Release();
    }
  }

  /// <inheritdoc />
  public Task<HealthCheckResult> Check(HealthCheckTag tag)
  {
    if (!isInitialized_)
    {
      return Task.FromResult(HealthCheckResult.Unhealthy("Not initialized"));
    }

    if (tag == HealthCheckTag.Liveness)
    {
      return CheckLiveness();
    }

    return Task.FromResult(HealthCheckResult.Healthy());
  }

  private async Task InitializeDatabase(CancellationToken cancellationToken)
  {
    // InitServices:InitDatabase disables the schema migration and the data seeding, which are then left to
    // another process (e.g. a dedicated init container). Only check that this process already migrated the
    // schema: IsUpgradeRequired reads the DbUp journal and does not modify the database.
    if (!initDatabase_.Init)
    {
      logger_.LogInformation("PostgreSQL schema initialization is disabled, checking that the schema is up to date");

      if (BuildUpgrader()
          .IsUpgradeRequired())
      {
        throw new SchemaNotUpToDateException();
      }

      return;
    }

    logger_.LogInformation("Initializing PostgreSQL schema");

    await using var connection = await GetConnectionAsync(cancellationToken)
                                   .ConfigureAwait(false);

    // DbUp opens its own connections against the same database, so the advisory lock
    // is held on a separate connection/transaction for the duration of the upgrade to
    // serialise concurrent instances migrating at the same time.
    await using var lockTransaction = await connection.BeginTransactionAsync(cancellationToken)
                                                      .ConfigureAwait(false);

    await using (var lockCmd = connection.CreateCommand())
    {
      lockCmd.Transaction = lockTransaction;

      // pg_advisory_xact_lock takes an exclusive lock identified by an arbitrary bigint key:
      // unlike a row/table lock, it isn't tied to any table and is automatically released when
      // the enclosing transaction (lockTransaction above) commits or rolls back, so it can't be
      // left dangling if the process crashes mid-migration. See
      // https://www.postgresql.org/docs/current/explicit-locking.html#ADVISORY-LOCKS
      // Concurrent instances (e.g. multiple replicas starting at once) block here until the
      // first one finishes running DbUp, preventing two instances from applying the same
      // migration scripts at once. The key (7243658712345678) is just an arbitrary constant
      // scoped to this lock's purpose; it has no meaning beyond namespacing it away from other
      // advisory locks on this database.
      lockCmd.CommandText = "SELECT pg_advisory_xact_lock(7243658712345678)";
      await lockCmd.ExecuteNonQueryAsync(cancellationToken)
                   .ConfigureAwait(false);
    }

    var result = BuildUpgrader()
      .PerformUpgrade();
    if (!result.Successful)
    {
      throw new InvalidOperationException("PostgreSQL schema migration failed",
                                          result.Error);
    }

    await lockTransaction.CommitAsync(cancellationToken)
                         .ConfigureAwait(false);

    await SeedInitData(connection,
                       cancellationToken)
      .ConfigureAwait(false);

    logger_.LogInformation("PostgreSQL schema initialized successfully");
  }

  // DbUp connects through the data source so that it validates the server certificate like the pool.
  private UpgradeEngine BuildUpgrader()
    => DeployChanges.To.PostgresqlDatabase(new PostgresqlConnectionManager(DataSource))
                    .WithScriptsEmbeddedInAssembly(Assembly.GetExecutingAssembly())
                    .WithTransactionPerScript()
                    .LogTo(logger_)
                    .Build();

  /// <summary>
  ///   Creates a new logical replication connection using the same credentials as the regular connection pool.
  ///   The caller is responsible for opening and disposing the connection.
  ///   Requires <c>wal_level = logical</c> on the PostgreSQL server (or <c>rds.logical_replication = 1</c> on AWS
  ///   RDS/Aurora).
  /// </summary>
  public LogicalReplicationConnection CreateReplicationConnection()
    => new(BuildReplicationConnectionString(options_));

  /// <summary>
  ///   Get a new connection from the pool
  /// </summary>
  /// <param name="cancellationToken">Cancellation token</param>
  /// <returns>An open NpgsqlConnection</returns>
  public ValueTask<NpgsqlConnection> GetConnectionAsync(CancellationToken cancellationToken = default)
    => DataSource.OpenConnectionAsync(cancellationToken);

  private async Task<HealthCheckResult> CheckLiveness()
  {
    try
    {
      await using var connection = await DataSource.OpenConnectionAsync()
                                                   .ConfigureAwait(false);
      await using var cmd = connection.CreateCommand();
      // The pool does not reset connections (NoResetOnClose, see BuildConnectionString): check that the
      // previous users of this connection left no session state behind.
      cmd.CommandText = @"
SELECT (SELECT count(*) FROM pg_settings WHERE source = 'session'),
       (SELECT count(*) FROM pg_class WHERE relnamespace = pg_my_temp_schema()),
       (SELECT count(*) FROM pg_listening_channels()),
       (SELECT count(*) FROM pg_cursors WHERE is_holdable)";
      await using var reader = await cmd.ExecuteReaderAsync()
                                        .ConfigureAwait(false);
      await reader.ReadAsync()
                  .ConfigureAwait(false);

      var settings         = reader.GetInt64(0);
      var temporaryTables  = reader.GetInt64(1);
      var listenedChannels = reader.GetInt64(2);
      var holdableCursors  = reader.GetInt64(3);

      if (settings + temporaryTables + listenedChannels + holdableCursors > 0)
      {
        logger_.LogError("A pooled PostgreSQL connection kept session state: {Settings} settings, {TemporaryTables} temporary tables, {ListenedChannels} listened channels, {HoldableCursors} holdable cursors",
                         settings,
                         temporaryTables,
                         listenedChannels,
                         holdableCursors);
      }

      return HealthCheckResult.Healthy();
    }
    catch (Exception ex)
    {
      return HealthCheckResult.Unhealthy("PostgreSQL connection failed",
                                         ex);
    }
  }

  private async Task SeedInitData(NpgsqlConnection  connection,
                                  CancellationToken cancellationToken)
  {
    foreach (var partition in initDatabase_.Partitions)
    {
      await using var cmd = connection.CreateCommand();
      cmd.CommandText = @"
INSERT INTO partitions (partition_id, parent_partition_ids, pod_reserved, pod_max, preemption_pct, priority, pod_configuration)
VALUES (@partition_id, @parent_partition_ids, @pod_reserved, @pod_max, @preemption_pct, @priority, @pod_configuration::jsonb)
ON CONFLICT (partition_id) DO NOTHING";
      cmd.Parameters.AddWithValue("partition_id",
                                  partition.PartitionId);
      cmd.Parameters.AddWithValue("parent_partition_ids",
                                  NpgsqlDbType.Array | NpgsqlDbType.Text,
                                  partition.ParentPartitionIds.ToArray());
      cmd.Parameters.AddWithValue("pod_reserved",
                                  partition.PodReserved);
      cmd.Parameters.AddWithValue("pod_max",
                                  partition.PodMax);
      cmd.Parameters.AddWithValue("preemption_pct",
                                  partition.PreemptionPercentage);
      cmd.Parameters.AddWithValue("priority",
                                  partition.Priority);
      cmd.Parameters.AddWithValue("pod_configuration",
                                  NpgsqlDbType.Text,
                                  partition.PodConfiguration is not null
                                    ? JsonSerializer.Serialize(partition.PodConfiguration.Configuration)
                                    : "{}");
      await cmd.ExecuteNonQueryAsync(cancellationToken)
               .ConfigureAwait(false);
    }

    await SeedAuthData(connection,
                       cancellationToken)
      .ConfigureAwait(false);
  }

  /// <summary>
  ///   Writes the roles, users and certificates of the configuration into the authentication tables.
  /// </summary>
  /// <remarks>
  ///   <see cref="InitDatabase" /> numbers the entries of each list by their position in the sorted list, and the
  ///   users and certificates reference roles and users by these ids. The rows must therefore follow the current
  ///   configuration: existing ids are overwritten, and the rows beyond the end of the list, left by a previous
  ///   configuration with more entries, are deleted. A list without entries leaves its table untouched, since
  ///   several init processes may seed the same database and only some of them carry the authentication
  ///   configuration. The three tables are written in a single transaction so that readers never see references
  ///   from one configuration resolved against another.
  /// </remarks>
  private async Task SeedAuthData(NpgsqlConnection  connection,
                                  CancellationToken cancellationToken)
  {
    await using var transaction = await connection.BeginTransactionAsync(cancellationToken)
                                                  .ConfigureAwait(false);

    if (initDatabase_.Roles.Any())
    {
      foreach (var role in initDatabase_.Roles)
      {
        await using var cmd = connection.CreateCommand();
        cmd.Transaction = transaction;
        cmd.CommandText = @"
INSERT INTO role_data (role_id, role_name, permissions)
VALUES (@role_id, @role_name, @permissions)
ON CONFLICT (role_id) DO UPDATE SET role_name = EXCLUDED.role_name, permissions = EXCLUDED.permissions";
        cmd.Parameters.AddWithValue("role_id",
                                    role.RoleId);
        cmd.Parameters.AddWithValue("role_name",
                                    role.RoleName);
        cmd.Parameters.AddWithValue("permissions",
                                    NpgsqlDbType.Array | NpgsqlDbType.Text,
                                    role.Permissions);
        await cmd.ExecuteNonQueryAsync(cancellationToken)
                 .ConfigureAwait(false);
      }

      await DeleteIdsFrom(transaction,
                          "DELETE FROM role_data WHERE role_id >= @count",
                          initDatabase_.Roles.Count,
                          cancellationToken)
        .ConfigureAwait(false);
    }

    if (initDatabase_.Users.Any())
    {
      foreach (var user in initDatabase_.Users)
      {
        await using var cmd = connection.CreateCommand();
        cmd.Transaction = transaction;
        cmd.CommandText = @"
INSERT INTO user_data (user_id, username, roles)
VALUES (@user_id, @username, @roles)
ON CONFLICT (user_id) DO UPDATE SET username = EXCLUDED.username, roles = EXCLUDED.roles";
        cmd.Parameters.AddWithValue("user_id",
                                    user.UserId);
        cmd.Parameters.AddWithValue("username",
                                    user.Username);
        cmd.Parameters.AddWithValue("roles",
                                    NpgsqlDbType.Array | NpgsqlDbType.Integer,
                                    user.Roles);
        await cmd.ExecuteNonQueryAsync(cancellationToken)
                 .ConfigureAwait(false);
      }

      await DeleteIdsFrom(transaction,
                          "DELETE FROM user_data WHERE user_id >= @count",
                          initDatabase_.Users.Count,
                          cancellationToken)
        .ConfigureAwait(false);
    }

    if (initDatabase_.Auths.Any())
    {
      foreach (var auth in initDatabase_.Auths)
      {
        await using var cmd = connection.CreateCommand();
        cmd.Transaction = transaction;
        cmd.CommandText = @"
INSERT INTO auth_data (auth_id, user_id, cn, fingerprint)
VALUES (@auth_id, @user_id, @cn, @fingerprint)
ON CONFLICT (auth_id) DO UPDATE SET user_id = EXCLUDED.user_id, cn = EXCLUDED.cn, fingerprint = EXCLUDED.fingerprint";
        cmd.Parameters.AddWithValue("auth_id",
                                    auth.AuthId);
        cmd.Parameters.AddWithValue("user_id",
                                    auth.UserId);
        cmd.Parameters.AddWithValue("cn",
                                    auth.Cn);
        cmd.Parameters.AddWithValue("fingerprint",
                                    (object?)auth.Fingerprint ?? DBNull.Value);
        await cmd.ExecuteNonQueryAsync(cancellationToken)
                 .ConfigureAwait(false);
      }

      await DeleteIdsFrom(transaction,
                          "DELETE FROM auth_data WHERE auth_id >= @count",
                          initDatabase_.Auths.Count,
                          cancellationToken)
        .ConfigureAwait(false);
    }

    await transaction.CommitAsync(cancellationToken)
                     .ConfigureAwait(false);
  }

  private static async Task DeleteIdsFrom(NpgsqlTransaction transaction,
                                          string            commandText,
                                          int               count,
                                          CancellationToken cancellationToken)
  {
    await using var cmd = transaction.Connection!.CreateCommand();
    cmd.Transaction = transaction;
    cmd.CommandText = commandText;
    cmd.Parameters.AddWithValue("count",
                                count);
    await cmd.ExecuteNonQueryAsync(cancellationToken)
             .ConfigureAwait(false);
  }

  // NoResetOnClose skips the DISCARD ALL that Npgsql sends when a pooled connection is reused.
  // It is safe only as long as no connection of the pool leaves session state behind:
  //   - no SET outside SET LOCAL
  //   - no temporary table
  //   - no session-level advisory lock (use pg_advisory_xact_lock instead)
  //   - no LISTEN
  //   - no WITH HOLD cursor
  // The liveness check logs an error when it finds leftover session settings, temporary tables,
  // listened channels or holdable cursors. Advisory locks are not checked.
  private static string BuildConnectionString(Options.PostgreSQL options)
  {
    NpgsqlConnectionStringBuilder builder;

    if (!string.IsNullOrEmpty(options.ConnectionString))
    {
      builder = new NpgsqlConnectionStringBuilder(options.ConnectionString)
                {
                  MaxPoolSize        = options.MaxPoolSize,
                  IncludeErrorDetail = true,
                  NoResetOnClose     = true,
                };

      if (options.Ssl)
      {
        // The validation callback set on the data source only works with Require.
        builder.SslMode = SslMode.Require;
      }

      ApplyServerCompatibilityMode(builder);
      return builder.ConnectionString;
    }

    builder = new NpgsqlConnectionStringBuilder
              {
                Host        = options.Host,
                Port        = options.Port,
                Database    = options.DatabaseName,
                MaxPoolSize = options.MaxPoolSize,
                SslMode = options.Ssl
                            ? SslMode.Require
                            : SslMode.Prefer,
                IncludeErrorDetail = true,
                NoResetOnClose     = true,
              };

    if (!string.IsNullOrEmpty(options.User))
    {
      builder.Username = options.User;
    }

    if (!string.IsNullOrEmpty(options.Password))
    {
      builder.Password = options.Password;
    }

    ApplyServerCompatibilityMode(builder);
    return builder.ConnectionString;
  }

  // NoTypeLoading skips the type loading query Npgsql sends on the first connection of each data source,
  // a multi-statement query that some sharding poolers refuse. Npgsql then only knows the built-in
  // types, which is all Core uses (text, bigint, boolean, timestamp, uuid, bytea, jsonb and their arrays).
  // Remove it before using a PostgreSQL enum, composite, domain or extension type: it would fail at runtime.
  private static void ApplyServerCompatibilityMode(NpgsqlConnectionStringBuilder builder)
    => builder.ServerCompatibilityMode = ServerCompatibilityMode.NoTypeLoading;

  private static string BuildReplicationConnectionString(Options.PostgreSQL options)
  {
    var builder = new NpgsqlConnectionStringBuilder(BuildConnectionString(options));

    // A replication connection does not accept a validation callback. Npgsql validates the server
    // certificate against CAFile itself, with a custom root trust like the callback, so it does not
    // need the system store either.
    if (options.Ssl)
    {
      builder.SslMode = options.AllowInsecureTls
                          ? SslMode.VerifyCA
                          : SslMode.VerifyFull;
      builder.RootCertificate = options.CAFile;
    }

    return builder.ConnectionString;
  }

  /// <summary>
  ///   Thrown when InitServices:InitDatabase is disabled and the schema has not been migrated yet
  /// </summary>
  private sealed class SchemaNotUpToDateException : InvalidOperationException
  {
    public SchemaNotUpToDateException()
      : base("PostgreSQL schema is not up to date and InitServices:InitDatabase is disabled: the database must be initialized by another process")
    {
    }
  }
}
