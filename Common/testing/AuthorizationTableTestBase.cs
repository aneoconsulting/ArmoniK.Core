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
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using ArmoniK.Core.Common.Exceptions;
using ArmoniK.Core.Common.Storage;

using NUnit.Framework;

namespace ArmoniK.Core.Common.Testing;

/// <summary>
///   Writes to a table in tests, as the reconciliation or the administration API would
/// </summary>
public static class AuthorizationTableWriting
{
  /// <summary>
  ///   Write a change at the stored revision
  /// </summary>
  /// <param name="table">The table</param>
  /// <param name="grants">Grants to write</param>
  /// <param name="sets">Versions of permission sets to write</param>
  /// <param name="deletedGrants">Identifiers of the grants to delete</param>
  /// <param name="deletedSets">Names of the permission sets to delete</param>
  /// <returns>The generation once the change is written</returns>
  public static async Task<long> WriteAsync(this IAuthorizationTable        table,
                                            IEnumerable<GrantData>?         grants        = null,
                                            IEnumerable<PermissionSetData>? sets          = null,
                                            IEnumerable<string>?            deletedGrants = null,
                                            IEnumerable<string>?            deletedSets   = null)
    => (await table.ApplyAsync(new AuthorizationChange(await table.GetConfigRevisionAsync()
                                                                  .ConfigureAwait(false),
                                                       (deletedGrants ?? []).ToList(),
                                                       (sets          ?? []).ToList(),
                                                       (deletedSets   ?? []).ToList(),
                                                       (grants        ?? []).ToList()))
                   .ConfigureAwait(false))!.Value;
}

[TestFixture]
public class AuthorizationTableTestBase
{
  [SetUp]
  public async Task SetUp()
  {
    GetAuthorizationTableInstance();

    if (!RunTests)
    {
      return;
    }

    await AuthorizationTable!.Init(CancellationToken.None)
                             .ConfigureAwait(false);
  }

  [TearDown]
  public virtual void TearDown()
  {
    AuthorizationTable = null;
    RunTests           = false;
  }

  protected IAuthorizationTable? AuthorizationTable;

  protected bool RunTests;

  public virtual void GetAuthorizationTableInstance()
  {
  }

  private static readonly DateTime Date = new(2026,
                                              10,
                                              8,
                                              12,
                                              0,
                                              0,
                                              DateTimeKind.Utc);

  private static GrantData Grant(string id)
    => new(id,
           "role:team",
           "session-view",
           null,
           AuthorizationOrigin.Config,
           Date);

  private static AuthorizationChange Change(int                     revision,
                                            IEnumerable<GrantData>? grants        = null,
                                            IEnumerable<string>?    deletedGrants = null)
    => new(revision,
           (deletedGrants ?? []).ToList(),
           [],
           [],
           (grants ?? []).ToList());

  [Test]
  public async Task GrantsRoundTrip()
  {
    if (RunTests)
    {
      var own = new GrantData("own",
                              "role:team",
                              "session-own",
                              "session.owner == request.caller && grant.principal in session.createdUnder",
                              AuthorizationOrigin.Config,
                              Date);
      var admin = new GrantData("admin",
                                "role:platform",
                                "cluster-admin",
                                null,
                                AuthorizationOrigin.Api,
                                Date);

      await AuthorizationTable!.WriteAsync([own, admin])
                               .ConfigureAwait(false);

      var grants = await AuthorizationTable.ListGrantsAsync()
                                           .ToListAsync()
                                           .ConfigureAwait(false);

      Assert.That(grants,
                  Is.EquivalentTo(new[]
                                  {
                                    own,
                                    admin,
                                  }));
    }
  }

  [Test]
  public async Task AGrantWrittenAgainReplacesTheStoredOne()
  {
    if (RunTests)
    {
      var grant = Grant("g");
      await AuthorizationTable!.WriteAsync([grant])
                               .ConfigureAwait(false);
      await AuthorizationTable!.WriteAsync([
                                 grant with
                                 {
                                   Principal = "role:other",
                                 },
                               ])
                               .ConfigureAwait(false);

      Assert.That((await AuthorizationTable.ListGrantsAsync()
                                           .ToListAsync()
                                           .ConfigureAwait(false)).Select(stored => stored.Principal),
                  Is.EqualTo(new[]
                             {
                               "role:other",
                             }));
    }
  }

  [Test]
  public async Task DeletingAnAbsentGrantIsSkipped()
  {
    if (RunTests)
    {
      await AuthorizationTable!.WriteAsync([Grant("g")])
                               .ConfigureAwait(false);

      await AuthorizationTable!.WriteAsync(deletedGrants: ["g"])
                               .ConfigureAwait(false);
      await AuthorizationTable!.WriteAsync(deletedGrants: ["g"])
                               .ConfigureAwait(false);

      Assert.That(await AuthorizationTable.ListGrantsAsync()
                                          .ToListAsync()
                                          .ConfigureAwait(false),
                  Is.Empty);
    }
  }

  [Test]
  public async Task AChangedGrantIsDeletedThenWrittenAgain()
  {
    if (RunTests)
    {
      await AuthorizationTable!.WriteAsync([Grant("g")])
                               .ConfigureAwait(false);

      var changed = Grant("g") with
                    {
                      Condition = "request.partition == \"q\"",
                    };
      await AuthorizationTable!.WriteAsync([changed],
                                           deletedGrants: ["g"])
                               .ConfigureAwait(false);

      Assert.That(await AuthorizationTable.ListGrantsAsync()
                                          .ToListAsync()
                                          .ConfigureAwait(false),
                  Is.EqualTo(new[]
                             {
                               changed,
                             }));
    }
  }

  [Test]
  public async Task PermissionSetVersionsAreKept()
  {
    if (RunTests)
    {
      await AuthorizationTable!.WriteAsync(sets:
                               [
                                 new PermissionSetData("reader",
                                                       1,
                                                       ["session:read"],
                                                       AuthorizationOrigin.Config),
                               ])
                               .ConfigureAwait(false);
      await AuthorizationTable!.WriteAsync(sets:
                               [
                                 new PermissionSetData("reader",
                                                       2,
                                                       ["session:read", "data:read"],
                                                       AuthorizationOrigin.Config),
                               ])
                               .ConfigureAwait(false);

      var current = await AuthorizationTable.ListPermissionSetsAsync()
                                            .ToListAsync()
                                            .ConfigureAwait(false);
      var first = await AuthorizationTable.GetPermissionSetVersionAsync("reader",
                                                                        1)
                                          .ConfigureAwait(false);

      Assert.That(current.Select(set => (set.Name, set.Version)),
                  Is.EqualTo(new[]
                             {
                               ("reader", 2),
                             }));
      Assert.That(current.Single()
                         .Permissions,
                  Is.EqualTo(new[]
                             {
                               "session:read",
                               "data:read",
                             }));
      Assert.That(first!.Permissions,
                  Is.EqualTo(new[]
                             {
                               "session:read",
                             }));
      Assert.That(await AuthorizationTable.GetPermissionSetVersionAsync("reader",
                                                                        3)
                                          .ConfigureAwait(false),
                  Is.Null);
    }
  }

  [Test]
  public async Task DeletingAPermissionSetKeepsItsHistory()
  {
    if (RunTests)
    {
      await AuthorizationTable!.WriteAsync(sets:
                               [
                                 new PermissionSetData("reader",
                                                       1,
                                                       ["session:read"],
                                                       AuthorizationOrigin.Api),
                               ])
                               .ConfigureAwait(false);

      await AuthorizationTable!.WriteAsync(deletedSets: ["reader"])
                               .ConfigureAwait(false);
      // Deleted again without effect
      await AuthorizationTable!.WriteAsync(deletedSets: ["reader"])
                               .ConfigureAwait(false);

      Assert.That(await AuthorizationTable.ListPermissionSetsAsync()
                                          .ToListAsync()
                                          .ConfigureAwait(false),
                  Is.Empty);
      Assert.That((await AuthorizationTable.GetPermissionSetVersionAsync("reader",
                                                                         1)
                                           .ConfigureAwait(false))?.Origin,
                  Is.EqualTo(AuthorizationOrigin.Api));
    }
  }

  [Test]
  public async Task TheConfigRevisionIsStored()
  {
    if (RunTests)
    {
      Assert.That(await AuthorizationTable!.GetConfigRevisionAsync()
                                           .ConfigureAwait(false),
                  Is.Zero);

      await AuthorizationTable.ApplyAsync(Change(3))
                              .ConfigureAwait(false);
      await AuthorizationTable.ApplyAsync(Change(5))
                              .ConfigureAwait(false);

      Assert.That(await AuthorizationTable.GetConfigRevisionAsync()
                                          .ConfigureAwait(false),
                  Is.EqualTo(5));
    }
  }

  [Test]
  public async Task AnOlderChangeWritesNothing()
  {
    if (RunTests)
    {
      var generation = await AuthorizationTable!.ApplyAsync(Change(5))
                                                .ConfigureAwait(false);

      Assert.That(await AuthorizationTable.ApplyAsync(Change(3,
                                                             [Grant("g")]))
                                          .ConfigureAwait(false),
                  Is.Null);
      Assert.That(await AuthorizationTable.GetConfigRevisionAsync()
                                          .ConfigureAwait(false),
                  Is.EqualTo(5));
      Assert.That(await AuthorizationTable.GetGenerationAsync()
                                          .ConfigureAwait(false),
                  Is.EqualTo(generation));
      Assert.That(await AuthorizationTable.ListGrantsAsync()
                                          .ToListAsync()
                                          .ConfigureAwait(false),
                  Is.Empty);
    }
  }

  [Test]
  public async Task EachChangeMovesTheGeneration()
  {
    if (RunTests)
    {
      Assert.That(await AuthorizationTable!.GetGenerationAsync()
                                           .ConfigureAwait(false),
                  Is.Zero);

      Assert.That(await AuthorizationTable!.WriteAsync([Grant("a")])
                                           .ConfigureAwait(false),
                  Is.EqualTo(1));
      Assert.That(await AuthorizationTable!.WriteAsync([Grant("b")])
                                           .ConfigureAwait(false),
                  Is.EqualTo(2));
      Assert.That(await AuthorizationTable.GetGenerationAsync()
                                          .ConfigureAwait(false),
                  Is.EqualTo(2));
    }
  }

  [Test]
  public async Task AReadGivesTheGrantsTheSetsAndTheirGeneration()
  {
    if (RunTests)
    {
      var set = new PermissionSetData("reader",
                                      1,
                                      ["session:read"],
                                      AuthorizationOrigin.Config);
      var generation = await AuthorizationTable!.WriteAsync([Grant("g")],
                                                            [set])
                                                .ConfigureAwait(false);

      var snapshot = await AuthorizationTable.ReadAsync()
                                             .ConfigureAwait(false);

      Assert.That(snapshot.Generation,
                  Is.EqualTo(generation));
      Assert.That(snapshot.Grants,
                  Is.EqualTo(new[]
                             {
                               Grant("g"),
                             }));
      Assert.That(snapshot.PermissionSets.Select(stored => (stored.Name, stored.Version)),
                  Is.EqualTo(new[]
                             {
                               ("reader", 1),
                             }));
    }
  }

  [Test]
  public async Task TheLatestVersionOfASetOutlivesItsDeletion()
  {
    if (RunTests)
    {
      await AuthorizationTable!.WriteAsync(sets:
                               [
                                 new PermissionSetData("reader",
                                                       1,
                                                       ["data:read"],
                                                       AuthorizationOrigin.Config),
                               ])
                               .ConfigureAwait(false);
      await AuthorizationTable!.WriteAsync(sets:
                               [
                                 new PermissionSetData("reader",
                                                       2,
                                                       ["data:read", "data:download"],
                                                       AuthorizationOrigin.Config),
                               ])
                               .ConfigureAwait(false);
      await AuthorizationTable!.WriteAsync(deletedSets: ["reader"])
                               .ConfigureAwait(false);

      Assert.That(await AuthorizationTable.GetLatestPermissionSetVersionAsync("reader")
                                          .ConfigureAwait(false),
                  Is.EqualTo(2));
      Assert.That(await AuthorizationTable.GetLatestPermissionSetVersionAsync("never-stored")
                                          .ConfigureAwait(false),
                  Is.Zero);
    }
  }

  [Test]
  public async Task AStoredVersionOfASetIsNeverRewritten()
  {
    if (RunTests)
    {
      await AuthorizationTable!.WriteAsync(sets:
                               [
                                 new PermissionSetData("reader",
                                                       1,
                                                       ["data:read", "data:download"],
                                                       AuthorizationOrigin.Config),
                               ])
                               .ConfigureAwait(false);

      // The same content, in another order, is written again without effect
      await AuthorizationTable!.WriteAsync(sets:
                               [
                                 new PermissionSetData("reader",
                                                       1,
                                                       ["data:download", "data:read"],
                                                       AuthorizationOrigin.Config),
                               ])
                               .ConfigureAwait(false);
      Assert.That(() => AuthorizationTable!.WriteAsync(sets:
                  [
                    new PermissionSetData("reader",
                                          1,
                                          ["data:delete"],
                                          AuthorizationOrigin.Config),
                  ]),
                  Throws.InstanceOf<PermissionSetVersionAlreadyExistsException>());
      Assert.That((await AuthorizationTable.GetPermissionSetVersionAsync("reader",
                                                                         1)
                                           .ConfigureAwait(false))!.Permissions,
                  Is.EquivalentTo(new[]
                                  {
                                    "data:read",
                                    "data:download",
                                  }));
    }
  }
}
