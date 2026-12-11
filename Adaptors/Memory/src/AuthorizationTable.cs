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
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using ArmoniK.Core.Base.DataStructures;
using ArmoniK.Core.Common.Exceptions;
using ArmoniK.Core.Common.Storage;

using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace ArmoniK.Core.Adapters.Memory;

/// <inheritdoc />
/// <remarks>Every access holds one lock, so that a change is written and read whole</remarks>
public class AuthorizationTable : IAuthorizationTable
{
  private readonly Dictionary<string, GrantData>                grants_   = new();
  private readonly Lock                                         lock_     = new();
  private readonly Dictionary<string, PermissionSetData>        sets_     = new();
  private readonly Dictionary<(string, int), PermissionSetData> versions_ = new();
  private          long                                         generation_;
  private          bool                                         isInitialized_;
  private          int                                          revision_;

  /// <inheritdoc />
  public Task<HealthCheckResult> Check(HealthCheckTag tag)
    => Task.FromResult(isInitialized_
                         ? HealthCheckResult.Healthy()
                         : HealthCheckResult.Unhealthy());

  /// <inheritdoc />
  public Task Init(CancellationToken cancellationToken)
  {
    isInitialized_ = true;
    return Task.CompletedTask;
  }

  /// <inheritdoc />
  public IAsyncEnumerable<GrantData> ListGrantsAsync(CancellationToken cancellationToken = default)
  {
    lock (lock_)
    {
      return grants_.Values.ToList()
                    .ToAsyncEnumerable();
    }
  }

  /// <inheritdoc />
  public IAsyncEnumerable<PermissionSetData> ListPermissionSetsAsync(CancellationToken cancellationToken = default)
  {
    lock (lock_)
    {
      return sets_.Values.ToList()
                  .ToAsyncEnumerable();
    }
  }

  /// <inheritdoc />
  public Task<PermissionSetData?> GetPermissionSetVersionAsync(string            name,
                                                               int               version,
                                                               CancellationToken cancellationToken = default)
  {
    lock (lock_)
    {
      return Task.FromResult(versions_.GetValueOrDefault((name, version)));
    }
  }

  /// <inheritdoc />
  public Task<int> GetLatestPermissionSetVersionAsync(string            name,
                                                      CancellationToken cancellationToken = default)
  {
    lock (lock_)
    {
      return Task.FromResult(versions_.Keys.Where(key => key.Item1 == name)
                                      .Select(key => key.Item2)
                                      .DefaultIfEmpty(0)
                                      .Max());
    }
  }

  /// <inheritdoc />
  public Task<int> GetConfigRevisionAsync(CancellationToken cancellationToken = default)
  {
    lock (lock_)
    {
      return Task.FromResult(revision_);
    }
  }

  /// <inheritdoc />
  public Task<long> GetGenerationAsync(CancellationToken cancellationToken = default)
  {
    lock (lock_)
    {
      return Task.FromResult(generation_);
    }
  }

  /// <inheritdoc />
  public Task<AuthorizationSnapshot> ReadAsync(CancellationToken cancellationToken = default)
  {
    lock (lock_)
    {
      return Task.FromResult(new AuthorizationSnapshot(generation_,
                                                       sets_.Values.ToList(),
                                                       grants_.Values.ToList()));
    }
  }

  /// <inheritdoc />
  public Task<long?> ApplyAsync(AuthorizationChange change,
                                CancellationToken   cancellationToken = default)
  {
    lock (lock_)
    {
      if (revision_ > change.Revision)
      {
        return Task.FromResult<long?>(null);
      }

      // Checked before anything is written, so that a refused change leaves nothing written
      foreach (var set in change.SetChanges)
      {
        if (versions_.TryGetValue((set.Name, set.Version),
                                  out var stored) && !stored.SameAs(set))
        {
          throw new PermissionSetVersionAlreadyExistsException($"Permission set {set.Name}@{set.Version} is already stored with other permissions");
        }
      }

      revision_ = change.Revision;

      foreach (var grant in change.GrantDeletions)
      {
        grants_.Remove(grant);
      }

      foreach (var set in change.SetChanges)
      {
        versions_.TryAdd((set.Name, set.Version),
                         set);
        sets_[set.Name] = set;
      }

      foreach (var set in change.SetDeletions)
      {
        sets_.Remove(set);
      }

      foreach (var grant in change.GrantCreations)
      {
        grants_[grant.GrantId] = grant;
      }

      return Task.FromResult<long?>(++generation_);
    }
  }
}
