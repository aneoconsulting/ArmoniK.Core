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
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;

using ArmoniK.Core.Base;
using ArmoniK.Core.Base.DataStructures;

using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging;

namespace ArmoniK.Core.Adapters.Broker;

internal class PullQueueStorage : IPullQueueStorage
{
  private readonly BrokerClient              client_;
  private readonly ILogger<PullQueueStorage> logger_;
  private          bool                      isInitialized_;

  public PullQueueStorage(BrokerClient              client,
                          ILogger<PullQueueStorage> logger)
  {
    client_ = client;
    logger_ = logger;
  }

  /// <inheritdoc />
  public int MaxPriority
    => Protocol.MaxPriority;

  /// <inheritdoc />
  /// <remarks>
  ///   The leases of a batch are renewed from the pull on: dispose the enumerator, so that the messages not
  ///   taken go back to the queue rather than stay renewed.
  /// </remarks>
  public async IAsyncEnumerable<IQueueMessageHandler> PullMessagesAsync(string                                     partitionId,
                                                                        int                                        nbMessages,
                                                                        [EnumeratorCancellation] CancellationToken cancellationToken = default)
  {
    var (lease, messages) = await client_.PullAsync(partitionId,
                                                    nbMessages,
                                                    cancellationToken)
                                         .ConfigureAwait(false);
    // Every lease is renewed from now on: the Pollster may take the next message of the batch only once the
    // previous task is done, long after the lease of a message that nothing would renew in the meantime.
    var handlers = new List<QueueMessageHandler>(messages.Count);
    var given    = 0;
    try
    {
      foreach (var m in messages)
      {
        handlers.Add(new QueueMessageHandler(client_,
                                             m,
                                             lease,
                                             logger_));
      }

      while (given < handlers.Count)
      {
        given++;
        yield return handlers[given - 1];
      }
    }
    finally
    {
      // The caller stopped early: the messages it never got go back to the queue, together, so that an
      // unreachable broker costs one lease rather than one per message.
      await Task.WhenAll(handlers.Skip(given)
                                 .Select(h => h.DisposeAsync()
                                               .AsTask()))
                .ConfigureAwait(false);
    }
  }

  /// <summary>
  ///   Healthy once initialized, including while the broker restarts: an unhealthy liveness is final
  ///   for the Pollster, and pull already absorbs the unavailability.
  /// </summary>
  public Task<HealthCheckResult> Check(HealthCheckTag tag)
    => Task.FromResult(isInitialized_
                         ? HealthCheckResult.Healthy()
                         : HealthCheckResult.Unhealthy("Plugin is not yet initialized."));

  /// <inheritdoc />
  public Task Init(CancellationToken cancellationToken)
  {
    // Resolved here, on the pull side only: a source that gives nothing fails at startup rather than at the first pull.
    if (client_.ResolveNode() is
        {
        } node)
    {
      logger_.LogInformation("Broker affinity declares node {NodeId}",
                             node);
    }

    isInitialized_ = true;
    return Task.CompletedTask;
  }
}
