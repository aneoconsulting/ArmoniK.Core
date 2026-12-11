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

using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using ArmoniK.Core.Adapters.MongoDB.Common;
using ArmoniK.Core.Adapters.MongoDB.Table.DataModel.Authorization;
using ArmoniK.Core.Base.DataStructures;
using ArmoniK.Core.Common.Exceptions;
using ArmoniK.Core.Common.Storage;
using ArmoniK.Core.Utils;

using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging;

using MongoDB.Driver;

namespace ArmoniK.Core.Adapters.MongoDB;

/// <inheritdoc />
/// <remarks>
///   Changes are written without transactions, which a standalone server does not support: each write is idempotent, so
///   that a change left partly written is completed by writing it again, and a change stops between its steps once a
///   later revision was stored. Two changes of different revisions written at the same time may still mix, until the
///   later one is written again
/// </remarks>
public class AuthorizationTable : IAuthorizationTable
{
  private const string RevisionId   = "revision";
  private const string GenerationId = "generation";

  private readonly ActivitySource                                                                          activitySource_;
  private readonly MongoCollectionProvider<GrantData, GrantDataModelMapping>                               grants_;
  private readonly ILogger<AuthorizationTable>                                                             logger_;
  private readonly MongoCollectionProvider<PermissionSetData, PermissionSetDataModelMapping>               sets_;
  private readonly MongoCollectionProvider<AuthorizationStateData, AuthorizationStateDataModelMapping>     state_;
  private readonly MongoCollectionProvider<PermissionSetVersionData, PermissionSetVersionDataModelMapping> versions_;
  private          bool                                                                                    isInitialized_;

  /// <summary>
  ///   Creates a new AuthorizationTable
  /// </summary>
  public AuthorizationTable(MongoCollectionProvider<GrantData, GrantDataModelMapping>                               grants,
                            MongoCollectionProvider<PermissionSetData, PermissionSetDataModelMapping>               sets,
                            MongoCollectionProvider<PermissionSetVersionData, PermissionSetVersionDataModelMapping> versions,
                            MongoCollectionProvider<AuthorizationStateData, AuthorizationStateDataModelMapping>     state,
                            ActivitySource                                                                          activitySource,
                            ILogger<AuthorizationTable>                                                             logger)
  {
    logger_         = logger;
    grants_         = grants;
    sets_           = sets;
    versions_       = versions;
    state_          = state;
    activitySource_ = activitySource;
  }

  /// <inheritdoc />
  public async Task<HealthCheckResult> Check(HealthCheckTag tag)
  {
    var result = await HealthCheckResultCombiner.Combine(tag,
                                                         $"{nameof(AuthorizationTable)} is not initialized",
                                                         grants_,
                                                         sets_,
                                                         versions_,
                                                         state_)
                                                .ConfigureAwait(false);

    return isInitialized_ && result.Status == HealthStatus.Healthy
             ? HealthCheckResult.Healthy()
             : HealthCheckResult.Unhealthy(result.Description);
  }

  /// <inheritdoc />
  public async Task Init(CancellationToken cancellationToken)
  {
    if (isInitialized_)
    {
      return;
    }

    await grants_.Init(cancellationToken)
                 .ConfigureAwait(false);
    await sets_.Init(cancellationToken)
               .ConfigureAwait(false);
    await versions_.Init(cancellationToken)
                   .ConfigureAwait(false);
    await state_.Init(cancellationToken)
                .ConfigureAwait(false);
    isInitialized_ = true;
  }

  /// <inheritdoc />
  public IAsyncEnumerable<GrantData> ListGrantsAsync(CancellationToken cancellationToken = default)
  {
    using var activity = activitySource_.StartActivity();
    return grants_.Get()
                  .FindAsync(FilterDefinition<GrantData>.Empty,
                             cancellationToken: cancellationToken)
                  .ToAsyncEnumerable(cancellationToken);
  }

  /// <inheritdoc />
  public IAsyncEnumerable<PermissionSetData> ListPermissionSetsAsync(CancellationToken cancellationToken = default)
  {
    using var activity = activitySource_.StartActivity();
    return sets_.Get()
                .FindAsync(FilterDefinition<PermissionSetData>.Empty,
                           cancellationToken: cancellationToken)
                .ToAsyncEnumerable(cancellationToken);
  }

  /// <inheritdoc />
  public async Task<PermissionSetData?> GetPermissionSetVersionAsync(string            name,
                                                                     int               version,
                                                                     CancellationToken cancellationToken = default)
  {
    using var activity = activitySource_.StartActivity();
    var id = VersionId(name,
                       version);
    var found = await versions_.Get()
                               .Find(data => data.Id == id)
                               .FirstOrDefaultAsync(cancellationToken)
                               .ConfigureAwait(false);

    return found is null
             ? null
             : new PermissionSetData(found.Name,
                                     found.Version,
                                     found.Permissions,
                                     found.Origin);
  }

  /// <inheritdoc />
  public async Task<int> GetLatestPermissionSetVersionAsync(string            name,
                                                            CancellationToken cancellationToken = default)
  {
    using var activity = activitySource_.StartActivity();
    var latest = await versions_.Get()
                                .Find(data => data.Name == name)
                                .SortByDescending(data => data.Version)
                                .Limit(1)
                                .FirstOrDefaultAsync(cancellationToken)
                                .ConfigureAwait(false);
    return latest?.Version ?? 0;
  }

  /// <inheritdoc />
  public async Task<int> GetConfigRevisionAsync(CancellationToken cancellationToken = default)
  {
    using var activity = activitySource_.StartActivity();
    var state = await state_.Get()
                            .Find(data => data.Id == RevisionId)
                            .FirstOrDefaultAsync(cancellationToken)
                            .ConfigureAwait(false);
    return state?.Revision ?? 0;
  }

  /// <inheritdoc />
  public async Task<long> GetGenerationAsync(CancellationToken cancellationToken = default)
  {
    using var activity = activitySource_.StartActivity();
    var state = await state_.Get()
                            .Find(data => data.Id == GenerationId)
                            .FirstOrDefaultAsync(cancellationToken)
                            .ConfigureAwait(false);
    return state?.Generation ?? 0;
  }

  /// <inheritdoc />
  public async Task<AuthorizationSnapshot> ReadAsync(CancellationToken cancellationToken = default)
  {
    // Read first: a change written while the grants are read moves it once written, so that they are read again
    var generation = await GetGenerationAsync(cancellationToken)
                       .ConfigureAwait(false);
    var sets = await ListPermissionSetsAsync(cancellationToken)
                     .ToListAsync(cancellationToken)
                     .ConfigureAwait(false);
    var grants = await ListGrantsAsync(cancellationToken)
                       .ToListAsync(cancellationToken)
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

    if (!await ClaimAsync(change.Revision,
                          cancellationToken)
           .ConfigureAwait(false))
    {
      return null;
    }

    if (change.GrantDeletions.Count != 0)
    {
      await grants_.Get()
                   .DeleteManyAsync(Builders<GrantData>.Filter.In(grant => grant.GrantId,
                                                                  change.GrantDeletions),
                                    cancellationToken)
                   .ConfigureAwait(false);
    }

    // Stopped between its steps once a later revision is stored, so that it mixes less with the later change
    if (await LaterRevisionAsync(change.Revision,
                                 cancellationToken)
          .ConfigureAwait(false))
    {
      return null;
    }

    foreach (var set in change.SetChanges)
    {
      await SetPermissionSetAsync(set,
                                  cancellationToken)
        .ConfigureAwait(false);
    }

    if (change.SetDeletions.Count != 0)
    {
      await sets_.Get()
                 .DeleteManyAsync(Builders<PermissionSetData>.Filter.In(set => set.Name,
                                                                        change.SetDeletions),
                                  cancellationToken)
                 .ConfigureAwait(false);
    }

    if (await LaterRevisionAsync(change.Revision,
                                 cancellationToken)
          .ConfigureAwait(false))
    {
      return null;
    }

    if (change.GrantCreations.Count != 0)
    {
      await grants_.Get()
                   .BulkWriteAsync(change.GrantCreations.Select(grant => new ReplaceOneModel<GrantData>(Builders<GrantData>.Filter.Eq(data => data.GrantId,
                                                                                                                                      grant.GrantId),
                                                                                                        grant)
                                                                         {
                                                                           IsUpsert = true,
                                                                         }),
                                   cancellationToken: cancellationToken)
                   .ConfigureAwait(false);
    }

    var state = await state_.Get()
                            .FindOneAndUpdateAsync(data => data.Id == GenerationId,
                                                   Builders<AuthorizationStateData>.Update.Inc(data => data.Generation,
                                                                                               1L),
                                                   new FindOneAndUpdateOptions<AuthorizationStateData>
                                                   {
                                                     IsUpsert       = true,
                                                     ReturnDocument = ReturnDocument.After,
                                                   },
                                                   cancellationToken)
                            .ConfigureAwait(false);
    return state.Generation;
  }

  // Store the revision of the change, unless a later one is stored
  private async Task<bool> ClaimAsync(int               revision,
                                      CancellationToken cancellationToken)
  {
    while (true)
    {
      try
      {
        await state_.Get()
                    .UpdateOneAsync(Builders<AuthorizationStateData>.Filter.Eq(data => data.Id,
                                                                               RevisionId) & Builders<AuthorizationStateData>.Filter.Lte(data => data.Revision,
                                                                                                                                         revision),
                                    Builders<AuthorizationStateData>.Update.Set(data => data.Revision,
                                                                                revision),
                                    new UpdateOptions
                                    {
                                      IsUpsert = true,
                                    },
                                    cancellationToken)
                    .ConfigureAwait(false);
        return true;
      }
      catch (MongoWriteException e) when (e.WriteError.Category == ServerErrorCategory.DuplicateKey)
      {
        // The document exists with a later revision, or was created meanwhile by another replica: read again to tell
        if (await LaterRevisionAsync(revision,
                                     cancellationToken)
              .ConfigureAwait(false))
        {
          return false;
        }
      }
    }
  }

  private async Task<bool> LaterRevisionAsync(int               revision,
                                              CancellationToken cancellationToken)
  {
    var stored = await GetConfigRevisionAsync(cancellationToken)
                   .ConfigureAwait(false);
    if (stored <= revision)
    {
      return false;
    }

    logger_.LogWarning("The change of revision {Revision} is stopped: revision {Stored} is stored",
                       revision,
                       stored);
    return true;
  }

  private async Task SetPermissionSetAsync(PermissionSetData permissionSet,
                                           CancellationToken cancellationToken)
  {
    var id = VersionId(permissionSet.Name,
                       permissionSet.Version);
    try
    {
      await versions_.Get()
                     .InsertOneAsync(new PermissionSetVersionData(id,
                                                                  permissionSet.Name,
                                                                  permissionSet.Version,
                                                                  permissionSet.Permissions,
                                                                  permissionSet.Origin),
                                     cancellationToken: cancellationToken)
                     .ConfigureAwait(false);
    }
    catch (MongoWriteException e) when (e.WriteError.Category == ServerErrorCategory.DuplicateKey)
    {
      // A stored version is never rewritten: written again only with the same content
      var stored = await GetPermissionSetVersionAsync(permissionSet.Name,
                                                      permissionSet.Version,
                                                      cancellationToken)
                     .ConfigureAwait(false);
      if (stored is null || !stored.SameAs(permissionSet))
      {
        throw new PermissionSetVersionAlreadyExistsException($"Permission set {permissionSet.Name}@{permissionSet.Version} is already stored with other permissions",
                                                             e);
      }
    }

    await sets_.Get()
               .ReplaceOneAsync(data => data.Name == permissionSet.Name,
                                permissionSet,
                                new ReplaceOptions
                                {
                                  IsUpsert = true,
                                },
                                cancellationToken)
               .ConfigureAwait(false);
  }

  private static string VersionId(string name,
                                  int    version)
    => $"{name}@{version}";
}
