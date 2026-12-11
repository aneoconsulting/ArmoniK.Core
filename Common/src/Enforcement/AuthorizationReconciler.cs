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

using ArmoniK.Core.Authorization;
using ArmoniK.Core.Common.Exceptions;
using ArmoniK.Core.Common.Injection.Options;
using ArmoniK.Core.Common.Storage;

using Microsoft.Extensions.Logging;

namespace ArmoniK.Core.Common.Enforcement;

/// <summary>
///   Makes the stored grants and permission sets written by the configuration match the configuration
/// </summary>
/// <remarks>
///   Grants and permission sets written by the administration API are never changed. A configuration older than
///   the one stored changes nothing, so that a replica restarting with a previous configuration does not bring
///   back a revoked grant. The change is computed from what is stored, written, then computed again until nothing is
///   left to write, so that a change that another replica wrote at the same time, or that a store without transactions
///   left partly written, is completed.
/// </remarks>
public class AuthorizationReconciler
{
  private const string Actor = "config";

  // Changes written before giving up, when other writers keep changing the grants
  private const int MaxChanges = 3;

  private readonly AuthorizationAudit               audit_;
  private readonly ILogger<AuthorizationReconciler> logger_;
  private readonly AuthorizationOptions             options_;
  private readonly IAuthorizationTable              table_;
  private readonly TimeProvider                     time_;

  /// <summary>
  ///   Build the reconciler
  /// </summary>
  public AuthorizationReconciler(IAuthorizationTable              table,
                                 AuthorizationOptions             options,
                                 AuthorizationAudit               audit,
                                 TimeProvider                     time,
                                 ILogger<AuthorizationReconciler> logger)
  {
    table_   = table;
    options_ = options;
    audit_   = audit;
    time_    = time;
    logger_  = logger;
  }

  /// <summary>
  ///   Reconcile the stored grants and permission sets with the configuration
  /// </summary>
  /// <param name="cancellationToken">Token used to cancel the execution of the method</param>
  /// <returns>Whether the configuration was applied, false when it is older than the stored one</returns>
  /// <exception cref="InvalidOperationException">
  ///   The configuration would leave a grant refused, or the stored grants still differ from it after several changes;
  ///   the change that would leave a grant refused is not written
  /// </exception>
  public async Task<bool> ReconcileAsync(CancellationToken cancellationToken = default)
  {
    var desiredSets = AuthorizationConfiguration.PermissionSets(options_.PermissionSets);
    var desiredGrants = AuthorizationConfiguration.Grants(options_.Grants)
                                                  .ToDictionary(grant => grant.Id,
                                                                StringComparer.Ordinal);

    for (var written = 0;; written++)
    {
      var revision = await table_.GetConfigRevisionAsync(cancellationToken)
                                 .ConfigureAwait(false);
      if (options_.ConfigRevision < revision)
      {
        logger_.LogWarning("Authorization configuration revision {Revision} is older than the stored revision {Stored}, it is not applied",
                           options_.ConfigRevision,
                           revision);
        return false;
      }

      var plan = await PlanAsync(desiredSets,
                                 desiredGrants,
                                 // Recorded once, though the stored sets are read again after each change
                                 written == 0,
                                 cancellationToken)
                   .ConfigureAwait(false);
      if (plan.Change.IsEmpty && revision == options_.ConfigRevision)
      {
        return true;
      }

      if (written == MaxChanges)
      {
        throw new InvalidOperationException($"The stored grants still differ from the authorization configuration after {MaxChanges} changes: " +
                                            "other writers keep changing them");
      }

      long? generation;
      try
      {
        generation = await table_.ApplyAsync(plan.Change,
                                             cancellationToken)
                                 .ConfigureAwait(false);
      }
      catch (PermissionSetVersionAlreadyExistsException e)
      {
        // Another writer stored this version of a set meanwhile, with other permissions: numbered again after it
        logger_.LogWarning(e,
                           "A permission set changed while the authorization configuration was written, it is written again");
        continue;
      }

      if (generation is null)
      {
        logger_.LogWarning("Authorization configuration revision {Revision} was overtaken by a later revision while it was written, it is not applied",
                           options_.ConfigRevision);
        return false;
      }

      Record(plan,
             generation.Value);
    }
  }

  // The change making the stored grants and sets match the configuration, checked to leave no grant refused
  private async Task<Plan> PlanAsync(IReadOnlyDictionary<string, PermissionSet> desiredSets,
                                     Dictionary<string, GrantDefinition>        desiredGrants,
                                     bool                                       recordFaults,
                                     CancellationToken                          cancellationToken)
  {
    var stored = await table_.ReadAsync(cancellationToken)
                             .ConfigureAwait(false);
    var storedSets = stored.PermissionSets.ToDictionary(set => set.Name,
                                                        StringComparer.Ordinal);

    // What the stored sets become
    var setChanges = new List<PermissionSetData>();
    foreach (var set in desiredSets.Values)
    {
      // As defined, Everything kept as such: versions running the same configuration store the same set
      var permissions = set.Names.ToList();
      // Unchanged, or written by the administration API, which is never changed. A malformed set of the configuration
      // is written again, which heals it
      if (storedSets.TryGetValue(set.Name,
                                 out var current) && (current.Origin != AuthorizationOrigin.Config || (current.Permissions is not null &&
                                                                                                       current.Permissions.Order(StringComparer.Ordinal)
                                                                                                              .SequenceEqual(permissions))))
      {
        continue;
      }

      // Numbered after every stored version: those of a set deleted before, kept for the audit records citing them, and
      // one a failed change wrote without making it current, which must not block the next change. The latest version is
      // written again when it holds these permissions, as when another writer of this configuration stored it since the
      // sets were read
      var latest = await table_.GetLatestPermissionSetVersionAsync(set.Name,
                                                                   cancellationToken)
                               .ConfigureAwait(false);
      var desired = new PermissionSetData(set.Name,
                                          latest,
                                          permissions,
                                          AuthorizationOrigin.Config);
      var latestSet = latest == 0
                        ? null
                        : await table_.GetPermissionSetVersionAsync(set.Name,
                                                                    latest,
                                                                    cancellationToken)
                                      .ConfigureAwait(false);
      setChanges.Add(latestSet is not null && latestSet.Permissions is not null && latestSet.SameAs(desired)
                       ? desired
                       : desired with
                         {
                           Version = latest + 1,
                         });
    }

    var setDeletions = storedSets.Values.Where(set => set.Origin == AuthorizationOrigin.Config && !desiredSets.ContainsKey(set.Name))
                                 .ToList();

    // An invalid set is left out as when deciding: the grants naming it are refused below. Parsed once, so that its
    // faults are recorded once
    var currentSets = AuthorizationConfiguration.StoredPermissionSets(storedSets.Values,
                                                                      recordFaults
                                                                        ? audit_
                                                                        : null);
    var finalSets = new Dictionary<string, PermissionSet>(currentSets,
                                                          StringComparer.Ordinal);
    foreach (var set in setDeletions)
    {
      finalSets.Remove(set.Name);
    }

    foreach (var set in setChanges)
    {
      finalSets[set.Name] = PermissionSet.FromNames(set.Name,
                                                    set.Version,
                                                    set.Permissions);
    }

    // What the stored grants become
    var apiGrants = stored.Grants.Where(grant => grant.Origin == AuthorizationOrigin.Api)
                          .ToList();
    var clash = apiGrants.Where(grant => desiredGrants.ContainsKey(grant.GrantId))
                         .Select(grant => grant.GrantId)
                         .ToList();
    if (clash.Count != 0)
    {
      throw new InvalidOperationException($"Grants of the configuration have the identifier of grants written by the administration API: {string.Join(", ", clash)}");
    }

    var configGrants = stored.Grants.Where(grant => grant.Origin == AuthorizationOrigin.Config)
                             .ToDictionary(grant => grant.GrantId,
                                           StringComparer.Ordinal);
    // A changed grant is deleted then written again, so that it is never read with part of each definition
    var grantDeletions = configGrants.Values.Where(grant => !desiredGrants.TryGetValue(grant.GrantId,
                                                                                       out var desired) || grant.ToDefinition() != desired)
                                     .ToList();
    var now = time_.GetUtcNow()
                   .UtcDateTime;
    var grantCreations = desiredGrants.Values.Where(desired => !configGrants.TryGetValue(desired.Id,
                                                                                         out var current) || current.ToDefinition() != desired)
                                      .Select(grant => new GrantData(grant.Id,
                                                                     grant.Principal,
                                                                     grant.PermissionSet,
                                                                     grant.Condition,
                                                                     AuthorizationOrigin.Config,
                                                                     now))
                                      .ToList();

    // A grant of the administration API already refused with the stored sets, such as one naming a malformed set, does
    // not block the configuration, which does not own it: it stays refused, recorded as a fault when deciding
    DecisionEngine.Build(apiGrants.Select(grant => grant.ToDefinition()),
                         currentSets,
                         out var refusedBefore);
    var alreadyRefused = refusedBefore.Select(refused => refused.Grant.Id)
                                      .ToHashSet(StringComparer.Ordinal);

    // Every grant must still be valid with the sets as they will be
    DecisionEngine.Build(desiredGrants.Values.Concat(apiGrants.Where(grant => !alreadyRefused.Contains(grant.GrantId))
                                                              .Select(grant => grant.ToDefinition())),
                         finalSets,
                         out var rejected);
    if (rejected.Count != 0)
    {
      throw new InvalidOperationException($"The authorization configuration is refused: {string.Join("; ", rejected.Select(r => r.Error.Message))}");
    }

    return new Plan(new AuthorizationChange(options_.ConfigRevision,
                                            grantDeletions.Select(grant => grant.GrantId)
                                                          .ToList(),
                                            setChanges,
                                            setDeletions.Select(set => set.Name)
                                                        .ToList(),
                                            grantCreations),
                    storedSets,
                    grantDeletions,
                    setDeletions);
  }

  // Recorded once written, in the order of the writes
  private void Record(Plan plan,
                      long generation)
  {
    foreach (var grant in plan.DeletedGrants)
    {
      audit_.RecordChange(Actor,
                          generation,
                          "GrantDeleted",
                          grant.GrantId,
                          grant);
    }

    foreach (var set in plan.Change.SetChanges)
    {
      audit_.RecordChange(Actor,
                          generation,
                          "PermissionSetChanged",
                          set.Name,
                          new
                          {
                            OldVersion = plan.StoredSets.GetValueOrDefault(set.Name)
                                             ?.Version,
                            NewVersion = set.Version,
                            set.Permissions,
                          });
    }

    foreach (var set in plan.DeletedSets)
    {
      audit_.RecordChange(Actor,
                          generation,
                          "PermissionSetDeleted",
                          set.Name,
                          new
                          {
                            OldVersion = set.Version,
                          });
    }

    foreach (var grant in plan.Change.GrantCreations)
    {
      audit_.RecordChange(Actor,
                          generation,
                          "GrantCreated",
                          grant.GrantId,
                          grant);
    }
  }

  private sealed record Plan(AuthorizationChange                   Change,
                             Dictionary<string, PermissionSetData> StoredSets,
                             List<GrantData>                       DeletedGrants,
                             List<PermissionSetData>               DeletedSets);
}
