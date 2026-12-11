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
using System.Threading.Tasks;

using ArmoniK.Core.Adapters.MongoDB.Common;
using ArmoniK.Core.Adapters.MongoDB.Table.DataModel.Authorization;
using ArmoniK.Core.Common.Enforcement;
using ArmoniK.Core.Common.Injection.Options;
using ArmoniK.Core.Common.Storage;
using ArmoniK.Core.Common.Testing;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;

using MongoDB.Bson;

using NUnit.Framework;

namespace ArmoniK.Core.Adapters.MongoDB.Tests;

public class AuthorizationTableTests : AuthorizationTableTestBase
{
  private MongoDatabaseProvider? tableProvider_;

  public override void TearDown()
  {
    tableProvider_?.Dispose();
    RunTests = false;
  }

  public override void GetAuthorizationTableInstance()
  {
    tableProvider_ = new MongoDatabaseProvider();
    AuthorizationTable = tableProvider_.GetServiceProvider()
                                       .GetRequiredService<IAuthorizationTable>();
    RunTests = true;
  }

  [Test]
  public async Task IncompleteDocumentsAreReadAndRefusedAlone()
  {
    var services = tableProvider_!.GetServiceProvider();
    var grants = services.GetRequiredService<MongoCollectionProvider<GrantData, GrantDataModelMapping>>()
                         .Get();
    var sets = services.GetRequiredService<MongoCollectionProvider<PermissionSetData, PermissionSetDataModelMapping>>()
                       .Get();

    // Written by hand or by a faulty writer: no creation date, no origin, no permission list
    await grants.Database.GetCollection<BsonDocument>(grants.CollectionNamespace.CollectionName)
                .InsertManyAsync([
                  new BsonDocument
                  {
                    {
                      "_id", "undated"
                    },
                    {
                      "Principal", "role:ops"
                    },
                    {
                      "PermissionSet", "ops"
                    },
                    {
                      "Origin", (int)AuthorizationOrigin.Api
                    },
                  },
                  new BsonDocument
                  {
                    {
                      "_id", "unowned"
                    },
                    {
                      "Principal", "role:ops"
                    },
                    {
                      "PermissionSet", "viewer"
                    },
                    {
                      "CreationDate", DateTime.UtcNow
                    },
                  },
                ])
                .ConfigureAwait(false);
    await sets.Database.GetCollection<BsonDocument>(sets.CollectionNamespace.CollectionName)
              .InsertOneAsync(new BsonDocument
                              {
                                {
                                  "_id", "ops"
                                },
                                {
                                  "Version", 1
                                },
                                {
                                  "Origin", (int)AuthorizationOrigin.Api
                                },
                              })
              .ConfigureAwait(false);

    var listed = await AuthorizationTable!.ListGrantsAsync()
                                          .ToDictionaryAsync(grant => grant.GrantId)
                                          .ConfigureAwait(false);
    Assert.That(listed.Keys,
                Is.EquivalentTo(new[]
                                {
                                  "undated",
                                  "unowned",
                                }));
    // Never deleted nor rewritten by the reconciliation
    Assert.That(listed["unowned"].Origin,
                Is.EqualTo(AuthorizationOrigin.Api));
    Assert.That((await AuthorizationTable.ListPermissionSetsAsync()
                                         .SingleAsync()
                                         .ConfigureAwait(false)).Permissions,
                Is.Null);

    // The grant naming the incomplete set is refused alone: the configuration is applied
    Assert.That(await new AuthorizationReconciler(AuthorizationTable,
                                                  new AuthorizationOptions
                                                  {
                                                    Authentication = CallerAuthentication.Xfcc,
                                                    ConfigRevision = 1,
                                                    PermissionSets =
                                                    [
                                                      new PermissionSetOption
                                                      {
                                                        Name        = "viewer",
                                                        Permissions = ["session:read"],
                                                      },
                                                    ],
                                                    Grants =
                                                    [
                                                      new GrantOption
                                                      {
                                                        Id            = "reader",
                                                        Principal     = "role:team",
                                                        PermissionSet = "viewer",
                                                      },
                                                    ],
                                                  },
                                                  new AuthorizationAudit(NullLoggerFactory.Instance),
                                                  TimeProvider.System,
                                                  NullLogger<AuthorizationReconciler>.Instance).ReconcileAsync()
                                                                                               .ConfigureAwait(false),
                Is.True);
    Assert.That(await AuthorizationTable.ListGrantsAsync()
                                        .Select(grant => grant.GrantId)
                                        .ToListAsync()
                                        .ConfigureAwait(false),
                Is.EquivalentTo(new[]
                                {
                                  "undated",
                                  "unowned",
                                  "reader",
                                }));
  }
}
