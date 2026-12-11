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
using System.Threading;
using System.Threading.Tasks;

using ArmoniK.Core.Adapters.PostgreSQL.Common;
using ArmoniK.Core.Common.Storage;
using ArmoniK.Core.Common.Testing;

using Microsoft.Extensions.DependencyInjection;

using Npgsql;

using NUnit.Framework;

namespace ArmoniK.Core.Adapters.PostgreSQL.Tests;

public class AuthorizationTableTests : AuthorizationTableTestBase
{
  private static readonly DateTime Date = new(2026,
                                              1,
                                              1,
                                              0,
                                              0,
                                              0,
                                              DateTimeKind.Utc);

  private PostgresDatabaseProvider? tableProvider_;

  public override void TearDown()
  {
    tableProvider_?.Dispose();
    RunTests = false;
  }

  public override void GetAuthorizationTableInstance()
  {
    tableProvider_ = new PostgresDatabaseProvider();
    AuthorizationTable = tableProvider_.GetServiceProvider()
                                       .GetRequiredService<IAuthorizationTable>();
    RunTests = true;
  }

  private static GrantData Grant(string id)
    => new(id,
           "role:team",
           "session-view",
           null,
           AuthorizationOrigin.Config,
           Date);

  private ValueTask<NpgsqlConnection> OpenAsync(PostgresDatabaseProvider? provider = null)
    => (provider ?? tableProvider_)!.GetServiceProvider()
                                    .GetRequiredService<NpgsqlConnectionProvider>()
                                    .GetConnectionAsync(CancellationToken.None);

  private static async Task<object?> ExecuteAsync(NpgsqlConnection connection,
                                                  string           sql)
  {
    await using var cmd = connection.CreateCommand();
    cmd.CommandText = sql;
    return await cmd.ExecuteScalarAsync()
                    .ConfigureAwait(false);
  }

  [Test]
  public async Task AFailedChangeLeavesNothingWritten()
  {
    await AuthorizationTable!.WriteAsync([Grant("kept")],
                             [
                               new PermissionSetData("reader",
                                                     ["data:read"],
                                                     AuthorizationOrigin.Config),
                             ])
                             .ConfigureAwait(false);
    var generation = await AuthorizationTable.GetGenerationAsync()
                                             .ConfigureAwait(false);

    // The grant and the set are written before a grant without principal is refused
    Assert.That(() => AuthorizationTable.ApplyAsync(new AuthorizationChange(1,
                                                                            ["kept"],
                                                                            [
                                                                              new PermissionSetData("reader",
                                                                                                    ["data:delete"],
                                                                                                    AuthorizationOrigin.Config),
                                                                            ],
                                                                            [],
                                                                            [
                                                                              Grant("created") with
                                                                              {
                                                                                Principal = null!,
                                                                              },
                                                                            ])),
                Throws.Exception);

    Assert.That(await AuthorizationTable.ListGrantsAsync()
                                        .Select(grant => grant.GrantId)
                                        .ToListAsync()
                                        .ConfigureAwait(false),
                Is.EqualTo(new[]
                           {
                             "kept",
                           }));
    Assert.That((await AuthorizationTable.ListPermissionSetsAsync()
                                         .SingleAsync()
                                         .ConfigureAwait(false)).Permissions,
                Is.EqualTo(new[]
                           {
                             "data:read",
                           }));
    Assert.That(await AuthorizationTable.GetConfigRevisionAsync()
                                        .ConfigureAwait(false),
                Is.Zero);
    Assert.That(await AuthorizationTable.GetGenerationAsync()
                                        .ConfigureAwait(false),
                Is.EqualTo(generation));
  }

  [Test]
  public async Task AChangeWaitsForTheOneBeingWrittenAndSeesItsRevision()
  {
    await AuthorizationTable!.WriteAsync()
                             .ConfigureAwait(false);

    // Another replica is writing a change of revision 5
    await using var other = await OpenAsync()
                              .ConfigureAwait(false);
    await using var transaction = await other.BeginTransactionAsync()
                                             .ConfigureAwait(false);
    await ExecuteAsync(other,
                       "SELECT revision FROM authorization_state WHERE id = 0 FOR UPDATE")
      .ConfigureAwait(false);

    var change = AuthorizationTable.ApplyAsync(new AuthorizationChange(1,
                                                                       [],
                                                                       [],
                                                                       [],
                                                                       [Grant("older")]));
    await Task.Delay(TimeSpan.FromMilliseconds(500))
              .ConfigureAwait(false);
    Assert.That(change.IsCompleted,
                Is.False);

    await ExecuteAsync(other,
                       "UPDATE authorization_state SET revision = 5, generation = generation + 1 WHERE id = 0")
      .ConfigureAwait(false);
    await transaction.CommitAsync()
                     .ConfigureAwait(false);

    Assert.That(await change.WaitAsync(TimeSpan.FromSeconds(10))
                            .ConfigureAwait(false),
                Is.Null);
    Assert.That(await AuthorizationTable.ListGrantsAsync()
                                        .ToListAsync()
                                        .ConfigureAwait(false),
                Is.Empty);
  }
}
