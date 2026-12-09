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
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

using ArmoniK.Core.Common.Pollster;
using ArmoniK.Core.Common.Pollster.TaskProcessingChecker;

using Microsoft.Extensions.Logging;

namespace ArmoniK.Core.Standalone;

/// <summary>
///   Reaches the agents running in the same process directly, instead of over HTTP: it reads the tasks they process,
///   and asks them to stop the tasks that are cancelled.
/// </summary>
public sealed class InProcessAgents : ITaskProcessingChecker, ICancelledTaskNotifier
{
  private readonly ILogger<InProcessAgents>               logger_;
  private readonly ConcurrentDictionary<string, Pollster> pollsters_ = new();

  /// <summary>
  ///   Creates the registry of the agents of the process
  /// </summary>
  /// <param name="logger">Logger used to report the agents that fail to stop their cancelled tasks</param>
  public InProcessAgents(ILogger<InProcessAgents> logger)
    => logger_ = logger;

  /// <inheritdoc />
  /// <remarks>
  ///   <para>
  ///     The pollster stops its cancelled tasks in process, through a call that takes no cancellation token, so
  ///     <paramref name="cancellationToken" /> is not used.
  ///   </para>
  ///   <para>
  ///     A failure is logged and not thrown, as the HTTP notification ignores the errors of the agent: the task may have
  ///     completed meanwhile, and the cancellation of the tasks and of the session must still be recorded.
  ///   </para>
  /// </remarks>
  public async Task NotifyAsync(string            ownerPodId,
                                CancellationToken cancellationToken)
  {
    if (!pollsters_.TryGetValue(ownerPodId,
                                out var pollster))
    {
      return;
    }

    try
    {
      await pollster.StopCancelledTask()
                    .ConfigureAwait(false);
    }
    catch (Exception e)
    {
      logger_.LogWarning(e,
                         "The agent {OwnerPodId} failed to stop its cancelled tasks",
                         ownerPodId);
    }
  }

  /// <inheritdoc />
  public Task<IReadOnlyCollection<string>> GetProcessingMessageIds(string            taskId,
                                                                   string            ownerPodId,
                                                                   CancellationToken cancellationToken)
    => Task.FromResult<IReadOnlyCollection<string>>(pollsters_.TryGetValue(ownerPodId,
                                                                           out var pollster) && pollster.TaskProcessing.TryGetValue(taskId,
                                                                                                                                    out var messageIds)
                                                      ? messageIds
                                                      : []);

  /// <summary>
  ///   Register the pollster of an agent, replacing the previous one with the same identifier
  /// </summary>
  /// <param name="ownerPodId">Identifier of the agent, as recorded in the tasks it owns</param>
  /// <param name="pollster">Pollster of the agent</param>
  public void Register(string   ownerPodId,
                       Pollster pollster)
    => pollsters_[ownerPodId] = pollster;

  /// <summary>
  ///   Unregister the pollster of an agent that stopped
  /// </summary>
  /// <param name="ownerPodId">Identifier of the agent, as recorded in the tasks it owns</param>
  public void Unregister(string ownerPodId)
    => pollsters_.TryRemove(ownerPodId,
                            out _);
}
