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

using ArmoniK.Utils.DocAttribute;

namespace ArmoniK.Core.Common.Injection.Options;

/// <summary>
///   Configuration for <see cref="Common.Pollster.Pollster" />
/// </summary>
[ExtractDocumentation("Options for Pollster")]
public class Pollster
{
  /// <summary>
  ///   Path to the section containing the values in the configuration object
  /// </summary>
  public const string SettingSection = nameof(Pollster);

  /// <summary>
  ///   Grace delay before the pollster cancels the task and put the message back into the queue
  /// </summary>
  public TimeSpan GraceDelay { get; set; } = TimeSpan.FromSeconds(5);

  /// <summary>
  ///   Timeout passed to IHost.StopAsync that will shutdown the application
  /// </summary>
  public TimeSpan ShutdownTimeout { get; set; } = TimeSpan.FromDays(1);

  /// <summary>
  ///   Maximum number of consecutive errors allowed in the pollster before it crashes
  ///   Negative values disable the check
  /// </summary>
  public int MaxErrorAllowed { get; set; } = 5;

  /// <summary>
  ///   Timeout before releasing the current acquired task and acquiring a new one
  ///   This happens in parallel of the execution of another task
  /// </summary>
  public TimeSpan TimeoutBeforeNextAcquisition { get; set; } = TimeSpan.FromSeconds(10);

  /// <summary>
  ///   Deprecated alias of <see cref="MaxPrefetchAttempts" />.
  /// </summary>
  /// <remarks>
  ///   Declared before <see cref="MaxPrefetchAttempts" /> on purpose: configuration is bound in declaration order,
  ///   so <see cref="MaxPrefetchAttempts" /> takes precedence when both are set.
  /// </remarks>
  [Obsolete($"Use {nameof(MaxPrefetchAttempts)} instead")]
  public int NbAcquisitionRetry
  {
    get => MaxPrefetchAttempts;
    set => MaxPrefetchAttempts = value;
  }

  /// <summary>
  ///   Number of acquisitions to try during the processing of a previous task (prefetch).
  ///   If the processing task is still running after that many acquisitions,
  ///   the Agent will stop acquiring tasks until the processing task has finished.
  ///   Set to 0 (or a negative value) to disable prefetch: a task is acquired only once the previous one has finished,
  ///   and the messages of a batch (see MessageBatchSize) are processed sequentially.
  /// </summary>
  public int MaxPrefetchAttempts { get; set; } = 3;

  /// <summary>
  ///   Maximum number of task inputs (payload and data dependencies) downloaded concurrently from the object storage
  ///   before the task is executed.
  ///   Set to `0` to use the number of threads, or to a negative value to remove the limit.
  /// </summary>
  public int DataPrefetchParallelism { get; set; }

  /// <summary>
  ///   Delay between consecutive re-reads of a task that is still in Pending status during acquisition,
  ///   to allow the submitter time to complete the transition to Submitted.
  /// </summary>
  public TimeSpan PendingRetryDelay { get; set; } = TimeSpan.FromMilliseconds(100);

  /// <summary>
  ///   Number of times to re-read a Pending task before postponing the message.
  ///   Covers the window between the queue push and the status update to Submitted that occurs during task submission.
  /// </summary>
  public int NbPendingRetry { get; set; } = 3;

  /// <summary>
  ///   Root directory for per-task staging folders.
  ///   Sub-directories are created here for each task and deleted after it completes
  /// </summary>
  public string SharedCacheFolder { get; set; } = "/cache/shared";

  /// <summary>
  ///   Persistent cache directory. Files are keyed by ResultId.
  ///   Can be shared across multiple agent processes on the same node.
  /// </summary>
  public string InternalCacheFolder { get; set; } = "/cache/internal";

  /// <summary>
  ///   Identifier of the queue partition
  /// </summary>
  public string PartitionId { get; set; } = "";

  /// <summary>
  ///   When a message is detected to be duplicated during the acquisition,
  ///   delays the message release to the queue.
  /// </summary>
  public TimeSpan MessageDuplicationDelay { get; set; } = TimeSpan.FromMinutes(2);

  /// <summary>
  ///   The delay after the agent has verified the other agent crashed before retrying the task.
  /// </summary>
  public TimeSpan ProcessingCrashedDelay { get; set; } = TimeSpan.FromSeconds(10);

  /// <summary>
  ///   Indicates that readiness health check fails when no tasks are available for this pollster.
  /// </summary>
  public bool FailReadinessIfNoTasks { get; set; }

  /// <summary>
  ///   Fraction of the space used (0–1) on the file system holding <see cref="InternalCacheFolder" /> above which LRU
  ///   eviction is triggered.
  ///   Set to `0` to disable caching entirely.
  /// </summary>
  /// <remarks>
  ///   When the cache usage reaches or exceeds this threshold, eviction policies may be applied to
  ///   remove items and free up space. Adjust this value to control how aggressively the cache manages its
  ///   capacity.
  /// </remarks>
  public double CacheEvictionThreshold { get; set; } = 0;

  /// <summary>
  ///   Maximum number of queue messages waiting to be released (acknowledged or negatively acknowledged) in background.
  ///   When the release queue is full, the pipeline stage releasing a message waits for a free place.
  ///   Once the release queue is closed (pipeline stopped), messages are released synchronously.
  ///   0 or negative for an unbounded queue: messages then never wait, but they can accumulate (and remain reserved
  ///   in the queue service) if the queue adapter slows down.
  /// </summary>
  public int MessageReleaseQueueCapacity { get; set; } = 8;

  /// <summary>
  ///   Maximum number of queue messages released (acknowledged or negatively acknowledged) concurrently in background.
  ///   0 for the number of threads, negative for no limit, as for ParallelForEach.
  /// </summary>
  public int MessageReleaseParallelism { get; set; } = 8;
}
