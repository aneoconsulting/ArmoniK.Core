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
using System.Threading;
using System.Threading.Tasks;

using ArmoniK.Core.Authorization;
using ArmoniK.Core.Base;

namespace ArmoniK.Core.Common.Storage;

/// <summary>
///   Who wrote a grant or a permission set
/// </summary>
public enum AuthorizationOrigin
{
  /// <summary>The deployment configuration, which owns it and reconciles it at startup</summary>
  Config,

  /// <summary>The administration API</summary>
  Api,
}

/// <summary>
///   A stored grant
/// </summary>
/// <param name="GrantId">Identifier of the grant</param>
/// <param name="Principal">Prefixed principal the grant is for, or <c>*</c></param>
/// <param name="PermissionSet">Name of the permission set given</param>
/// <param name="Condition">Text of the condition, null for a grant without condition</param>
/// <param name="Origin">Who wrote the grant</param>
/// <param name="CreationDate">When the grant was written</param>
public record GrantData(string              GrantId,
                        string              Principal,
                        string              PermissionSet,
                        string?             Condition,
                        AuthorizationOrigin Origin,
                        DateTime            CreationDate)
{
  /// <summary>
  ///   The grant as written, to be validated
  /// </summary>
  /// <returns>The grant definition</returns>
  public GrantDefinition ToDefinition()
    => new(GrantId,
           Principal,
           PermissionSet,
           Condition);
}

/// <summary>
///   A stored permission set
/// </summary>
/// <param name="Name">Name of the set</param>
/// <param name="Permissions">Names of the permissions</param>
/// <param name="Origin">Who wrote the set</param>
public record PermissionSetData(string              Name,
                                IList<string>       Permissions,
                                AuthorizationOrigin Origin);

/// <summary>
///   A change of the stored grants and permission sets, written in this order so that a change read partly written
///   allows nothing that neither the grants before it nor those after it allow: grants deleted first, then permission
///   sets (deleted, then written), then grants created
/// </summary>
/// <param name="Revision">Revision of the configuration the change comes from</param>
/// <param name="GrantDeletions">Identifiers of the grants to delete, including the grants changed</param>
/// <param name="SetChanges">Permission sets to write, replacing the stored ones of the same name</param>
/// <param name="SetDeletions">Names of the permission sets to delete</param>
/// <param name="GrantCreations">Grants to write, including the grants changed</param>
public record AuthorizationChange(int                              Revision,
                                  IReadOnlyList<string>            GrantDeletions,
                                  IReadOnlyList<PermissionSetData> SetChanges,
                                  IReadOnlyList<string>            SetDeletions,
                                  IReadOnlyList<GrantData>         GrantCreations)
{
  /// <summary>Whether the change writes no grant and no permission set</summary>
  public bool IsEmpty
    => GrantDeletions.Count == 0 && SetChanges.Count == 0 && SetDeletions.Count == 0 && GrantCreations.Count == 0;
}

/// <summary>
///   The stored grants and permission sets, with the generation read before them
/// </summary>
/// <param name="Generation">Generation of the grants and permission sets, read before them</param>
/// <param name="PermissionSets">Every permission set</param>
/// <param name="Grants">Every grant</param>
public record AuthorizationSnapshot(long                             Generation,
                                    IReadOnlyList<PermissionSetData> PermissionSets,
                                    IReadOnlyList<GrantData>         Grants);

/// <summary>
///   Storage of the grants and permission sets of the access model
/// </summary>
/// <remarks>
///   Grants and permission sets are only written by <see cref="ApplyAsync" />, which moves the generation once the change
///   is written. A store with transactions writes a change whole or not at all; another may leave a change partly
///   written when it fails, until a later change completes it, and a reader may read it partly written: the order of
///   the writes of <see cref="AuthorizationChange" /> bounds what such a read gives.
/// </remarks>
public interface IAuthorizationTable : IInitializable
{
  /// <summary>
  ///   Every stored grant
  /// </summary>
  /// <param name="cancellationToken">Token used to cancel the execution of the method</param>
  /// <returns>The grants</returns>
  IAsyncEnumerable<GrantData> ListGrantsAsync(CancellationToken cancellationToken = default);

  /// <summary>
  ///   Every stored permission set
  /// </summary>
  /// <param name="cancellationToken">Token used to cancel the execution of the method</param>
  /// <returns>The permission sets</returns>
  IAsyncEnumerable<PermissionSetData> ListPermissionSetsAsync(CancellationToken cancellationToken = default);

  /// <summary>
  ///   Revision of the configuration the stored grants come from, 0 when none was stored
  /// </summary>
  /// <param name="cancellationToken">Token used to cancel the execution of the method</param>
  /// <returns>The revision</returns>
  Task<int> GetConfigRevisionAsync(CancellationToken cancellationToken = default);

  /// <summary>
  ///   The generation of the grants and permission sets, moved by every change once it is written
  /// </summary>
  /// <param name="cancellationToken">Token used to cancel the execution of the method</param>
  /// <returns>The generation, 0 when nothing was ever changed</returns>
  Task<long> GetGenerationAsync(CancellationToken cancellationToken = default);

  /// <summary>
  ///   The grants and permission sets, with the generation read before them: when a change is written meanwhile, the
  ///   generation it moves differs from the one returned
  /// </summary>
  /// <param name="cancellationToken">Token used to cancel the execution of the method</param>
  /// <returns>The grants and permission sets</returns>
  Task<AuthorizationSnapshot> ReadAsync(CancellationToken cancellationToken = default);

  /// <summary>
  ///   Write a change, unless the stored revision is later than its own. Written again, a change has no further effect:
  ///   a grant or a set deleted that is absent is skipped, and a grant or a set written replaces the stored one
  /// </summary>
  /// <param name="change">The change</param>
  /// <param name="cancellationToken">Token used to cancel the execution of the method</param>
  /// <returns>The generation once the change is written, null when the stored revision is later than its own</returns>
  Task<long?> ApplyAsync(AuthorizationChange change,
                         CancellationToken   cancellationToken = default);
}
