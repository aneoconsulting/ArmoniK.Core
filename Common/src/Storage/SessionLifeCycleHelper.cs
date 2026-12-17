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

using ArmoniK.Core.Base.DataStructures;
using ArmoniK.Core.Common.Exceptions;

namespace ArmoniK.Core.Common.Storage;

/// <summary>
///   Helper to manage sessions
/// </summary>
public static class SessionLifeCycleHelper
{
  /// <summary>
  ///   Create a session with default options for the tasks
  /// </summary>
  /// <param name="sessionTable">Interface to manage session states</param>
  /// <param name="partitionTable">Interface to manage partition states</param>
  /// <param name="partitionIds">Partitions the tasks from the created session are allowed to access</param>
  /// <param name="defaultTaskOptions">Default options for the tasks in the session</param>
  /// <param name="defaultPartition">Default partition for the session</param>
  /// <param name="cancellationToken">Token used to cancel the execution of the method</param>
  /// <param name="owner">Principal recorded as owner, null when the session is created without authorization</param>
  /// <param name="createdUnder">Principals of the grants that permitted the creation of the session</param>
  /// <returns>
  ///   The ID of the created session
  /// </returns>
  /// <exception cref="PartitionNotFoundException">when the partition is not found</exception>
  /// <exception cref="PartitionNotInSessionException">
  ///   when the creation was authorized and the partition of the default task options is not one of the session
  /// </exception>
  public static async Task<string> CreateSession(ISessionTable        sessionTable,
                                                 IPartitionTable      partitionTable,
                                                 IList<string>        partitionIds,
                                                 TaskOptions          defaultTaskOptions,
                                                 string               defaultPartition,
                                                 CancellationToken    cancellationToken = default,
                                                 string?              owner             = null,
                                                 IEnumerable<string>? createdUnder      = null)
  {
    if (DeclaresNoPartition(partitionIds))
    {
      partitionIds.Clear();
      partitionIds.Add(defaultPartition);
    }

    if (!await partitionTable.ArePartitionsExistingAsync(partitionIds,
                                                         cancellationToken)
                             .ConfigureAwait(false))
    {
      throw new PartitionNotFoundException("One of the partitions does not exist");
    }

    if (string.IsNullOrEmpty(defaultTaskOptions.PartitionId))
    {
      defaultTaskOptions = defaultTaskOptions with
                           {
                             PartitionId = defaultPartition,
                           };
    }

    // An authorized creation was decided on the partitions of the session only: its default task options must use one
    // of them, or the session would run tasks in a partition its creation was not decided on. Checked once the creation
    // is allowed, so that a caller refused learns nothing of the partitions, the default one included
    if (owner is not null && !partitionIds.Contains(defaultTaskOptions.PartitionId))
    {
      throw new
        PartitionNotInSessionException($"The partition {defaultTaskOptions.PartitionId} of the default task options is not one of the partitions of the session: " +
                                       $"[{string.Join(", ", partitionIds.Distinct())}]");
    }

    if (!await partitionTable.ArePartitionsExistingAsync(new[]
                                                         {
                                                           defaultTaskOptions.PartitionId,
                                                         },
                                                         cancellationToken)
                             .ConfigureAwait(false))
    {
      throw new PartitionNotFoundException("The partition in the task options does not exist");
    }

    var sessionId = await sessionTable.SetSessionDataAsync(partitionIds,
                                                           defaultTaskOptions,
                                                           owner,
                                                           createdUnder ?? Array.Empty<string>(),
                                                           cancellationToken)
                                      .ConfigureAwait(false);
    return sessionId;
  }

  /// <summary>
  ///   The partitions a session creation puts in play: the declared partitions, the default one when none is declared
  /// </summary>
  /// <remarks>
  ///   The partition of the default task options is not one of them: an authorized creation checks that it is one of
  ///   these, see <see cref="CreateSession" />, so that a session never uses a partition its creation was not decided on
  /// </remarks>
  /// <param name="partitionIds">Partitions declared by the request</param>
  /// <param name="defaultPartition">Default partition of the deployment</param>
  /// <returns>The partitions, without duplicates</returns>
  public static IReadOnlySet<string> EffectivePartitions(IEnumerable<string> partitionIds,
                                                         string              defaultPartition)
  {
    var partitions = partitionIds.ToHashSet();

    return DeclaresNoPartition(partitions)
             ? [defaultPartition]
             : partitions;
  }

  /// <summary>
  ///   Whether a session creation declares no partition, and is then put in the default one
  /// </summary>
  /// <param name="partitionIds">Partitions declared by the request</param>
  /// <returns>Whether no partition is declared</returns>
  private static bool DeclaresNoPartition(ICollection<string> partitionIds)
    => partitionIds.All(string.IsNullOrEmpty);
}
