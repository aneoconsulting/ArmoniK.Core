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
using System.Diagnostics;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;

using ArmoniK.Core.Base;
using ArmoniK.Core.Base.DataStructures;

using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace ArmoniK.Core.Adapters.Memory;

/// <summary>
///   In-memory queue, implementing both <see cref="IPushQueueStorage" /> and <see cref="IPullQueueStorage" />.
/// </summary>
/// <remarks>
///   <para>
///     There is one queue per partition. Messages are pulled by decreasing priority, then in the order they were pushed.
///   </para>
///   <para>
///     A pulled message is invisible until its handler is disposed. Depending on
///     <see cref="IQueueMessageHandler.Status" />
///     when it is disposed, it is:
///     <list type="bullet">
///       <item>
///         <see cref="QueueMessageStatus.Waiting" />, <see cref="QueueMessageStatus.Running" />,
///         <see cref="QueueMessageStatus.Failed" />: put back at its place at the front of the queue;
///       </item>
///       <item><see cref="QueueMessageStatus.Postponed" />: put back at the end of the queue;</item>
///       <item>
///         <see cref="QueueMessageStatus.Processed" />, <see cref="QueueMessageStatus.Cancelled" />,
///         <see cref="QueueMessageStatus.Poisonous" />: removed.
///       </item>
///     </list>
///   </para>
///   <para>
///     As with other queues, the same task can be pushed several times: each push is a distinct message.
///   </para>
/// </remarks>
public class QueueStorage : IPullQueueStorage, IPushQueueStorage
{
  /// <summary>
  ///   Default time a pull waits for a message when the queue is empty
  /// </summary>
  public static readonly TimeSpan DefaultPullWaitTime = TimeSpan.FromSeconds(1);

  private readonly Lock lock_ = new();

  private readonly Dictionary<string, PartitionQueue> partitions_ = new();

  private readonly TimeSpan pullWaitTime_;

  private long order_;

  /// <summary>
  ///   Creates an empty queue
  /// </summary>
  public QueueStorage()
    : this(DefaultPullWaitTime)
  {
  }

  /// <summary>
  ///   Creates an empty queue
  /// </summary>
  /// <param name="pullWaitTime">Time a pull waits for a message when the queue is empty</param>
  internal QueueStorage(TimeSpan pullWaitTime)
    => pullWaitTime_ = pullWaitTime;

  /// <inheritdoc />
  public Task<HealthCheckResult> Check(HealthCheckTag tag)
    => Task.FromResult(HealthCheckResult.Healthy());

  /// <inheritdoc />
  public Task Init(CancellationToken cancellationToken)
    => Task.CompletedTask;

  /// <inheritdoc />
  public int MaxPriority
    => 100;

  /// <inheritdoc />
  /// <remarks>
  ///   When the queue of the partition is empty, the pull waits until messages are pushed or released in this partition,
  ///   for at most the pull wait time, as other queues do: pollers calling it in a loop do not spin on an empty queue.
  ///   Messages pulled but not enumerated, when the enumeration stops early, are put back in the queue.
  ///   As in the AMQP adapter, a cancelled token throws <see cref="OperationCanceledException" />, whether it is
  ///   cancelled before the call or while waiting.
  /// </remarks>
  public async IAsyncEnumerable<IQueueMessageHandler> PullMessagesAsync(string                                     partitionId,
                                                                        int                                        nbMessages,
                                                                        [EnumeratorCancellation] CancellationToken cancellationToken = default)
  {
    cancellationToken.ThrowIfCancellationRequested();

    // Nothing can be returned: do not wait, as the AMQP adapter does not
    if (nbMessages <= 0)
    {
      yield break;
    }

    var waited = Stopwatch.StartNew();

    List<MessageHandler> messages;
    while (true)
    {
      messages = TryDequeue(partitionId,
                            nbMessages,
                            out var enqueued);

      var remaining = pullWaitTime_ - waited.Elapsed;
      if (messages.Count > 0 || remaining <= TimeSpan.Zero)
      {
        break;
      }

      try
      {
        // Another pull can take the messages first: try again until the deadline
        await enqueued.WaitAsync(remaining,
                                 cancellationToken)
                      .ConfigureAwait(false);
      }
      catch (TimeoutException)
      {
        // No message pushed in time: the last attempt returns what is available, possibly nothing
      }
    }

    var handedOut = 0;
    try
    {
      foreach (var message in messages)
      {
        handedOut++;
        yield return message;
      }
    }
    finally
    {
      // Put back the messages that were not handed out, when the enumeration stops early.
      // Their status is Waiting, so putting them back does not throw.
      for (var i = handedOut; i < messages.Count; i++)
      {
        messages[i]
          .Release();
      }
    }
  }

  /// <inheritdoc />
  public Task PushMessagesAsync(IEnumerable<MessageData> messages,
                                string                   partitionId,
                                CancellationToken        cancellationToken = default)
  {
    cancellationToken.ThrowIfCancellationRequested();

    var newMessages = messages.ToList();

    lock (lock_)
    {
      foreach (var message in newMessages)
      {
        var order = ++order_;
        Enqueue(new QueuedMessage($"Message#{order}",
                                  partitionId,
                                  message.TaskId,
                                  message.Options.Priority,
                                  order));
      }

      if (newMessages.Count > 0)
      {
        GetPartition(partitionId)
          .SignalEnqueued();
      }
    }

    return Task.CompletedTask;
  }

  /// <summary>
  ///   Take the available messages of a partition
  /// </summary>
  /// <param name="partitionId">Partition of the messages</param>
  /// <param name="nbMessages">Maximal number of messages to take</param>
  /// <param name="enqueued">Task completed when messages are put in the queue of the partition after this call</param>
  /// <returns>
  ///   The handlers of the messages taken, possibly none
  /// </returns>
  private List<MessageHandler> TryDequeue(string   partitionId,
                                          int      nbMessages,
                                          out Task enqueued)
  {
    var messages = new List<MessageHandler>();

    lock (lock_)
    {
      var partition = GetPartition(partitionId);

      while (messages.Count < nbMessages && partition.Messages.TryDequeue(out var message,
                                                                          out _))
      {
        messages.Add(new MessageHandler(this,
                                        message)
                     {
                       ReceptionDateTime = DateTime.UtcNow,
                     });
      }

      enqueued = partition.Enqueued;
    }

    return messages;
  }

  /// <summary>
  ///   Get the queue of a partition, creating it if needed. Must be called under the lock.
  /// </summary>
  /// <param name="partitionId">Partition of the queue</param>
  /// <returns>
  ///   The queue of the partition
  /// </returns>
  private PartitionQueue GetPartition(string partitionId)
  {
    if (!partitions_.TryGetValue(partitionId,
                                 out var partition))
    {
      partition = new PartitionQueue();
      partitions_.Add(partitionId,
                      partition);
    }

    return partition;
  }

  /// <summary>
  ///   Put a message in the queue of its partition. Must be called under the lock.
  /// </summary>
  /// <param name="message">Message to enqueue</param>
  private void Enqueue(QueuedMessage message)
    // Lower elements are dequeued first: negate the priority so that the highest priority comes first,
    // then the lowest order, so that messages of the same priority come out in the order they were pushed.
    => GetPartition(message.PartitionId)
       .Messages.Enqueue(message,
                         (-message.Priority, message.Order));

  /// <summary>
  ///   Apply the status of a pulled message whose handler is disposed
  /// </summary>
  /// <param name="message">Message pulled from the queue</param>
  /// <param name="status">Status of the handler when it is disposed</param>
  private void Release(QueuedMessage      message,
                       QueueMessageStatus status)
  {
    lock (lock_)
    {
      switch (status)
      {
        case QueueMessageStatus.Waiting:
        case QueueMessageStatus.Running:
        case QueueMessageStatus.Failed:
          // Back at its place, at the front of the queue
          Enqueue(message);
          GetPartition(message.PartitionId)
            .SignalEnqueued();
          break;
        case QueueMessageStatus.Postponed:
          // Back at the end of the queue
          Enqueue(message with
                  {
                    Order = ++order_,
                  });
          GetPartition(message.PartitionId)
            .SignalEnqueued();
          break;
        case QueueMessageStatus.Processed:
        case QueueMessageStatus.Cancelled:
        case QueueMessageStatus.Poisonous:
          break;
        default:
          throw new ArgumentOutOfRangeException(nameof(status),
                                                status,
                                                $"Unknown {nameof(QueueMessageStatus)}");
      }
    }
  }

  /// <summary>
  ///   Queue of a partition
  /// </summary>
  private sealed class PartitionQueue
  {
    private TaskCompletionSource enqueued_ = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>
    ///   Messages of the partition, by priority then order
    /// </summary>
    public PriorityQueue<QueuedMessage, (int priority, long order)> Messages { get; } = new();

    /// <summary>
    ///   Task completed when messages are next put in this queue. Used to wake up the pulls waiting on it.
    /// </summary>
    public Task Enqueued
      => enqueued_.Task;

    /// <summary>
    ///   Wake up the pulls waiting for messages in this queue. Must be called under the lock.
    /// </summary>
    public void SignalEnqueued()
    {
      var enqueued = enqueued_;
      enqueued_ = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      enqueued.TrySetResult();
    }
  }

  /// <summary>
  ///   Message stored in the queue
  /// </summary>
  /// <param name="Id">
  ///   Identifier of the message, kept when the message is put back in the queue, as AMQP and NATS do: the pollster
  ///   compares it with the messages being processed to recognise a redelivered message
  /// </param>
  /// <param name="PartitionId">Partition of the message</param>
  /// <param name="TaskId">Task of the message</param>
  /// <param name="Priority">Priority of the message, higher is pulled first</param>
  /// <param name="Order">Order of the message among the messages of the same priority, lower is pulled first</param>
  private sealed record QueuedMessage(string Id,
                                      string PartitionId,
                                      string TaskId,
                                      int    Priority,
                                      long   Order);

  /// <summary>
  ///   Handler of a pulled message
  /// </summary>
  private sealed class MessageHandler : IQueueMessageHandler
  {
    private readonly QueuedMessage message_;
    private readonly QueueStorage  queue_;
    private          int           disposed_;

    public MessageHandler(QueueStorage  queue,
                          QueuedMessage message)
    {
      queue_   = queue;
      message_ = message;
    }

    /// <inheritdoc />
    [Obsolete("ArmoniK now manages loss of link with the queue")]
    public CancellationToken CancellationToken { get; set; } = CancellationToken.None;

    /// <inheritdoc />
    public string MessageId
      => message_.Id;

    /// <inheritdoc />
    public string TaskId
      => message_.TaskId;

    /// <inheritdoc />
    public QueueMessageStatus Status { get; set; } = QueueMessageStatus.Waiting;

    /// <inheritdoc />
    public DateTime ReceptionDateTime { get; init; }

    /// <inheritdoc />
    public ValueTask DisposeAsync()
    {
      Release();
      return ValueTask.CompletedTask;
    }

    /// <summary>
    ///   Apply the status of the handler to its message, only once
    /// </summary>
    /// <remarks>
    ///   If applying the status throws, for an unknown status, the handler stays undisposed, so that the message is not
    ///   lost: disposing it again with a valid status releases it.
    /// </remarks>
    public void Release()
    {
      if (Interlocked.Exchange(ref disposed_,
                               1) != 0)
      {
        return;
      }

      try
      {
        queue_.Release(message_,
                       Status);
      }
      catch
      {
        Volatile.Write(ref disposed_,
                       0);
        throw;
      }
    }
  }
}
