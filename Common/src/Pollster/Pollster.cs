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
using System.Diagnostics.CodeAnalysis;
using System.Diagnostics.Metrics;
using System.Linq;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;

using ArmoniK.Api.Common.Options;
using ArmoniK.Api.Common.Utils;
using ArmoniK.Core.Base;
using ArmoniK.Core.Base.DataStructures;
using ArmoniK.Core.Common.gRPC.Services;
using ArmoniK.Core.Common.Meter;
using ArmoniK.Core.Common.Pollster.TaskProcessingChecker;
using ArmoniK.Core.Common.Storage;
using ArmoniK.Core.Common.Stream.Worker;
using ArmoniK.Core.Common.Utils;
using ArmoniK.Core.Utils;
using ArmoniK.Core.Utils.Uuid;
using ArmoniK.Utils;

using Grpc.Core;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging;

using Submitter = ArmoniK.Core.Common.Injection.Options.Submitter;

namespace ArmoniK.Core.Common.Pollster;

/// <summary>
///   Controls the polling and processing of tasks from the queue, manages task execution lifecycle,
///   and provides health check capabilities.
/// </summary>
public class Pollster : IInitializable
{
  // Fields documentation
  private readonly ActivitySource             activitySource_;
  private readonly IAgentHandler              agentHandler_;
  private readonly DataCacheMetrics           dataCacheMetrics_;
  private readonly DataPrefetcher             dataPrefetcher_;
  private readonly ExceptionManager           exceptionManager_;
  private readonly HealthCheckRecord          healthCheckRecord_;
  private readonly ILogger<Pollster>          logger_;
  private readonly ILoggerFactory             loggerFactory_;
  private readonly int                        messageBatchSize_;
  private readonly QueueMessageReleaser       messageReleaser_;
  private readonly MeterHolder                meterHolder_;
  private readonly IObjectStorage             objectStorage_;
  private readonly string                     ownerPodId_;
  private readonly string                     ownerPodName_;
  private readonly Counter<int>               pipeliningCounter_;
  private readonly Injection.Options.Pollster pollsterOptions_;
  private readonly IPullQueueStorage          pullQueueStorage_;
  private readonly IPushQueueStorage          pushQueueStorage_;
  private readonly IResultTable               resultTable_;
  private readonly RunningTaskQueue           runningTaskQueue_;
  private readonly ISessionTable              sessionTable_;
  private readonly ISubmitter                 submitter_;
  private readonly Submitter                  submitterOptions_;
  private readonly TaskProcessingRegistry     taskProcessing_ = new();
  private readonly ITaskProcessingChecker     taskProcessingChecker_;
  private readonly ITaskTable                 taskTable_;
  private readonly IUuidGenerator             uuidGenerator_;
  private readonly IWorkerStreamHandler       workerStreamHandler_;
  private          bool                       endLoopReached_;
  private          HealthCheckResult?         healthCheckFailedResult_;

  /// <summary>
  ///   Initializes a new instance of the <see cref="Pollster" /> class.
  /// </summary>
  /// <param name="pullQueueStorage">The storage service for pulling tasks from the queue.</param>
  /// <param name="pushQueueStorage">The storage service for pushing tasks into the queue.</param>
  /// <param name="dataPrefetcher">The service to prefetch data needed for task execution.</param>
  /// <param name="options">Configuration options for the compute plane.</param>
  /// <param name="pollsterOptions">Specific options for the pollster behavior.</param>
  /// <param name="submitterOptions">Specific options for the submitter behavior.</param>
  /// <param name="exceptionManager">Manager to handle and record exceptions.</param>
  /// <param name="activitySource">Source for activity tracking and tracing.</param>
  /// <param name="logger">Logger for the pollster.</param>
  /// <param name="loggerFactory">Factory to create loggers for child components.</param>
  /// <param name="objectStorage">Storage for task-related objects.</param>
  /// <param name="resultTable">Table to store task results.</param>
  /// <param name="submitter">Service to submit new tasks.</param>
  /// <param name="sessionTable">Table to manage sessions.</param>
  /// <param name="taskTable">Table to store and retrieve task information.</param>
  /// <param name="taskProcessingChecker">Service to check if tasks can be processed.</param>
  /// <param name="workerStreamHandler">Handler for worker streams.</param>
  /// <param name="agentHandler">Handler for agents.</param>
  /// <param name="runningTaskQueue">Queue for running tasks.</param>
  /// <param name="messageReleaser">Service releasing the queue messages in background.</param>
  /// <param name="identifier">Identifier for the agent running the pollster.</param>
  /// <param name="meterHolder">Holder for metrics collection.</param>
  /// <param name="dataCacheMetrics">Metrics of the data served by the cache or fetched from the object storage.</param>
  /// <param name="healthCheckRecord">Record for the health check of the application.</param>
  /// <param name="uuidGenerator">Generator of UUIDs</param>
  /// <exception cref="ArgumentOutOfRangeException">Thrown when message batch size is less than 1.</exception>
  public Pollster(IPullQueueStorage          pullQueueStorage,
                  IPushQueueStorage          pushQueueStorage,
                  DataPrefetcher             dataPrefetcher,
                  ComputePlane               options,
                  Injection.Options.Pollster pollsterOptions,
                  Submitter                  submitterOptions,
                  ExceptionManager           exceptionManager,
                  ActivitySource             activitySource,
                  ILogger<Pollster>          logger,
                  ILoggerFactory             loggerFactory,
                  IObjectStorage             objectStorage,
                  IResultTable               resultTable,
                  ISubmitter                 submitter,
                  ISessionTable              sessionTable,
                  ITaskTable                 taskTable,
                  ITaskProcessingChecker     taskProcessingChecker,
                  IWorkerStreamHandler       workerStreamHandler,
                  IAgentHandler              agentHandler,
                  RunningTaskQueue           runningTaskQueue,
                  QueueMessageReleaser       messageReleaser,
                  AgentIdentifier            identifier,
                  MeterHolder                meterHolder,
                  DataCacheMetrics           dataCacheMetrics,
                  HealthCheckRecord          healthCheckRecord,
                  [FromKeyedServices(UuidServiceKey.Monotonic)]
                  IUuidGenerator uuidGenerator)
  {
    if (options.MessageBatchSize < 1)
    {
      throw new ArgumentOutOfRangeException(nameof(options),
                                            $"The minimum value for {nameof(ComputePlane.MessageBatchSize)} is 1.");
    }

    if (string.IsNullOrEmpty(pollsterOptions.PartitionId))
    {
      throw new ArgumentException("pollsterOptions.PartitionId is not set",
                                  nameof(pollsterOptions.PartitionId));
    }

    logger_                = logger;
    loggerFactory_         = loggerFactory;
    activitySource_        = activitySource;
    pullQueueStorage_      = pullQueueStorage;
    pushQueueStorage_      = pushQueueStorage;
    exceptionManager_      = exceptionManager;
    dataPrefetcher_        = dataPrefetcher;
    pollsterOptions_       = pollsterOptions;
    messageBatchSize_      = options.MessageBatchSize;
    objectStorage_         = objectStorage;
    resultTable_           = resultTable;
    submitter_             = submitter;
    sessionTable_          = sessionTable;
    taskTable_             = taskTable;
    taskProcessingChecker_ = taskProcessingChecker;
    workerStreamHandler_   = workerStreamHandler;
    agentHandler_          = agentHandler;
    runningTaskQueue_      = runningTaskQueue;
    messageReleaser_       = messageReleaser;
    meterHolder_           = meterHolder;
    dataCacheMetrics_      = dataCacheMetrics;
    submitterOptions_      = submitterOptions;
    healthCheckRecord_     = healthCheckRecord;
    uuidGenerator_         = uuidGenerator;
    ownerPodId_            = identifier.OwnerPodId;
    ownerPodName_          = identifier.OwnerPodName;

    var started = DateTime.UtcNow;
    meterHolder_.Meter.CreateObservableCounter("uptime",
                                               () => (DateTime.UtcNow - started).TotalMilliseconds,
                                               "Milliseconds",
                                               "Duration from pollster start",
                                               meterHolder_.Tags);

    pipeliningCounter_ = meterHolder_.Meter.CreateCounter<int>("pipeline",
                                                               "Tasks",
                                                               "Number of tasks in the pipeline",
                                                               meterHolder_.Tags);

    meterHolder.Meter.CreateObservableGauge("TaskRunningTime",
                                            () => taskProcessing_.Handlers()
                                                                 .MinBy(taskHandler => taskHandler.StartedAt) switch
                                                  {
                                                    null => 0.0,
                                                    // ReSharper disable once PatternAlwaysMatches
                                                    TaskHandler taskHandler => (DateTime.UtcNow - taskHandler.StartedAt).TotalMilliseconds,
                                                  },
                                            "Milliseconds",
                                            "Running time of the oldest task still processing by the Pollster",
                                            meterHolder_.Tags);

    meterHolder.Meter.CreateObservableGauge("TaskStartTime",
                                            () => (taskProcessing_.Handlers()
                                                                  .MinBy(taskHandler => taskHandler.StartedAt) switch
                                                   {
                                                     null => TimeSpan.MaxValue,
                                                     // ReSharper disable once PatternAlwaysMatches
                                                     TaskHandler taskHandler => taskHandler.StartedAt - DateTime.UnixEpoch,
                                                   }).TotalSeconds,
                                            "Seconds",
                                            "Start time of the oldest task still processing by the Pollster",
                                            meterHolder_.Tags);
  }

  /// <summary>
  ///   Gets the ids of the queue messages currently being processed, by task id.
  /// </summary>
  public IReadOnlyDictionary<string, string[]> TaskProcessing
    => taskProcessing_.Snapshot();

  /// <summary>
  ///   Initializes the pollster and its dependencies.
  /// </summary>
  /// <param name="cancellationToken">Token to cancel the initialization.</param>
  /// <returns>A task representing the asynchronous initialization operation.</returns>
  public async Task Init(CancellationToken cancellationToken)
    => await Task.WhenAll(pullQueueStorage_.Init(cancellationToken),
                          dataPrefetcher_.Init(cancellationToken),
                          workerStreamHandler_.Init(cancellationToken),
                          objectStorage_.Init(cancellationToken),
                          resultTable_.Init(cancellationToken),
                          sessionTable_.Init(cancellationToken),
                          taskTable_.Init(cancellationToken))
                 .ConfigureAwait(false);

  /// <summary>
  ///   Performs health checks on the pollster and its dependencies.
  /// </summary>
  /// <param name="tag">The type of health check to perform.</param>
  /// <returns>The health check result.</returns>
  public async Task<HealthCheckResult> Check(HealthCheckTag tag)
  {
    if (healthCheckFailedResult_ is not null)
    {
      return healthCheckFailedResult_ ?? HealthCheckResult.Unhealthy("Health Check failed previously so this polling agent should be destroyed.");
    }

    if (endLoopReached_ && tag != HealthCheckTag.Liveness)
    {
      return HealthCheckResult.Unhealthy("End of main loop reached, no more tasks will be executed.");
    }

    // no need for description because this check is registered as the agent health check and it will add proper metadata.
    var result = await HealthCheckResultCombiner.Combine(tag,
                                                         string.Empty,
                                                         pullQueueStorage_,
                                                         dataPrefetcher_,
                                                         workerStreamHandler_,
                                                         objectStorage_,
                                                         resultTable_,
                                                         sessionTable_,
                                                         taskTable_)
                                                .ConfigureAwait(false);

    if (result.Status == HealthStatus.Unhealthy && tag == HealthCheckTag.Liveness)
    {
      healthCheckFailedResult_ = result;
    }

    if (pollsterOptions_.FailReadinessIfNoTasks && tag == HealthCheckTag.Readiness && taskProcessing_.IsEmpty)
    {
      return HealthCheckResult.Unhealthy("No tasks to process");
    }

    return result;
  }

  /// <summary>
  ///   Stops any cancelled tasks that are currently being processed.
  /// </summary>
  /// <returns>A task representing the asynchronous operation.</returns>
  public async Task StopCancelledTask()
  {
    foreach (var taskHandler in taskProcessing_.Handlers())
    {
      await taskHandler.StopCancelledTask()
                       .ConfigureAwait(false);
    }
  }

  /// <summary>
  ///   Main processing loop for the pollster that fetches and processes tasks.
  /// </summary>
  /// <returns>A task representing the asynchronous operation.</returns>
  public async Task MainLoop()
  {
    try
    {
      exceptionManager_.Register();
      await Init(exceptionManager_.EarlyCancellationToken)
        .ConfigureAwait(false);

      using var logLoop = logger_.LogFunction(functionName: $"{nameof(Pollster)}.{nameof(MainLoop)}.prefetchTask.WhileLoop");

      // Number of tasks acquired while the currently running task was still busy (ie: prefetched tasks)
      // that could not be sent to the running stage before TimeoutBeforeNextAcquisition.
      var prefetchAttempts = 0;
      var prefetchDisabled = pollsterOptions_.MaxPrefetchAttempts <= 0;

      // Wait for the running task to finish. Returns false if the pollster is stopping.
      async Task<bool> WaitForRunningTask()
      {
        try
        {
          await runningTaskQueue_.WaitForReader(Timeout.InfiniteTimeSpan,
                                                exceptionManager_.EarlyCancellationToken)
                                 .ConfigureAwait(false);
          return true;
        }
        catch (Exception e) when (e is OperationCanceledException or ChannelClosedException)
        {
          return false;
        }
      }

      while (!exceptionManager_.EarlyCancellationToken.IsCancellationRequested)
      {
        if (healthCheckFailedResult_ is not null)
        {
          var hcr = healthCheckFailedResult_.Value;
          exceptionManager_.FatalError(logger_,
                                       hcr.Exception,
                                       "Health Check failed with status {Status} thus no more tasks will be executed:\n{Description}",
                                       hcr.Status,
                                       hcr.Description);
          return;
        }

        // When no more prefetch attempts are allowed (always the case if prefetch is disabled),
        // wait for the running task to finish before pulling and acquiring new tasks.
        if (prefetchAttempts >= pollsterOptions_.MaxPrefetchAttempts)
        {
          logger_.LogDebug("Waiting for processing task to finish before acquiring a new task");
          if (!await WaitForRunningTask()
                 .ConfigureAwait(false))
          {
            break;
          }

          prefetchAttempts = 0;
        }

        logger_.LogTrace("Trying to fetch messages");

        using var logIter =
          logger_.LogFunction(functionName: $"{nameof(Pollster)}.{nameof(MainLoop)}.prefetchTask.WhileLoop.{nameof(pullQueueStorage_.PullMessagesAsync)}");

        try
        {
          // Messages are wrapped so that their release (ack/nack) is performed in background by `messageReleaser_`
          // instead of blocking the pipeline stage that releases them.
          await using var messages = pullQueueStorage_.PullMessagesAsync(pollsterOptions_.PartitionId,
                                                                         messageBatchSize_,
                                                                         exceptionManager_.EarlyCancellationToken)
                                                      .Select(IQueueMessageHandler (message) => new AsyncReleaseQueueMessageHandler(message,
                                                                                                                                    messageReleaser_))
                                                      .GetAsyncEnumerator(exceptionManager_.EarlyCancellationToken);

          // `messagesDispose` is guaranteed to be disposed *before* `messages` because it is defined _after_
          await using var messagesDispose = new Deferrer([SuppressMessage("ReSharper",
                                                                          "AccessToDisposedClosure")]
                                                         async () =>
                                                         {
                                                           // This deferrer is used to properly dispose every message when the pollster should stop due to
                                                           // too many errors or fatal error (broken worker, for instance)
                                                           // Messages may not be all disposed in case the DisposeAsync method throws an exception
                                                           // whereas it should not (good practices encourage to avoid this behavior)
                                                           var first = true;

                                                           while (await messages.MoveNextAsync()
                                                                                .ConfigureAwait(false))
                                                           {
                                                             if (first)
                                                             {
                                                               logger_.LogDebug("Start of queue messages disposition");
                                                               first = false;
                                                             }

                                                             await messages.Current.DisposeIgnoreErrorAsync(logger_)
                                                                           .ConfigureAwait(false);
                                                           }
                                                         });

          while (await messages.MoveNextAsync()
                               .ConfigureAwait(false))
          {
            var             message        = messages.Current;
            await using var messageDispose = new Deferrer(() => message.DisposeIgnoreErrorAsync(logger_));

            // Prefetch disabled: the messages of the batch are processed sequentially,
            // each task being acquired only once the previous one has finished.
            if (prefetchDisabled && !await WaitForRunningTask()
                                       .ConfigureAwait(false))
            {
              break;
            }

            var taskHandlerLogger = loggerFactory_.CreateLogger<TaskHandler>();
            using var _ = taskHandlerLogger.BeginNamedScope("Prefetch messageHandler",
                                                            ("messageHandler", message.MessageId),
                                                            ("taskId", message.TaskId),
                                                            ("ownerPodId", ownerPodId_));

            taskHandlerLogger.LogDebug("Start a new Task to process the messageHandler");

            var taskHandler = new TaskHandler(sessionTable_,
                                              taskTable_,
                                              resultTable_,
                                              pushQueueStorage_,
                                              objectStorage_,
                                              submitter_,
                                              dataPrefetcher_,
                                              workerStreamHandler_,
                                              message,
                                              taskProcessingChecker_,
                                              ownerPodId_,
                                              ownerPodName_,
                                              activitySource_,
                                              agentHandler_,
                                              taskHandlerLogger,
                                              pollsterOptions_,
                                              submitterOptions_,
                                              handler =>
                                              {
                                                taskProcessing_.Remove(message,
                                                                       handler);
                                                pipeliningCounter_.Add(-1);
                                              },
                                              exceptionManager_,
                                              new FunctionExecutionMetrics<TaskHandler>(meterHolder_),
                                              dataCacheMetrics_,
                                              healthCheckRecord_,
                                              uuidGenerator_);
            pipeliningCounter_.Add(1);
            // Message has been "acquired" by the taskHandler and will be disposed by the TaskHandler
            messageDispose.Reset();

            // Automatically dispose the taskHandler in case of error.
            // Once the taskHandler has been successfully sent,
            // the responsibility of the dispose is transferred.
            await using var taskHandlerDispose = new Deferrer(taskHandler);

            if (!taskProcessing_.TryAdd(message,
                                        taskHandler))
            {
              message.Status = QueueMessageStatus.Processed;
              // TaskHandler is disposed automatically by `taskHandlerDispose`
              continue;
            }

            try
            {
              if (await taskHandler.AcquireTask()
                                   .ConfigureAwait(false) != AcquisitionStatus.Acquired)
              {
                // TaskHandler is disposed automatically by `taskHandlerDispose`
                continue;
              }

              await taskHandler.PreProcessing()
                               .ConfigureAwait(false);

              try
              {
                await runningTaskQueue_.WriteAsync(taskHandler,
                                                   pollsterOptions_.TimeoutBeforeNextAcquisition,
                                                   exceptionManager_.EarlyCancellationToken)
                                       .ConfigureAwait(false);

                // TaskHandler has been successfully sent to the next stage of the pipeline
                // So remove the automatic dispose of the TaskHandler
                taskHandlerDispose.Reset();

                // A new task is now running: the prefetch attempts are counted from scratch for this one
                prefetchAttempts = 0;
              }
              catch (Exception e) when (e is TimeoutException or OperationCanceledException)
              {
                // The running task is still busy (or the pollster is stopping): give the task back to the queue
                await taskHandler.ReleaseAndPostponeTask()
                                 .ConfigureAwait(false);
                prefetchAttempts += 1;
              }
              catch
              {
                await taskHandler.ReleaseAndPostponeTask()
                                 .ConfigureAwait(false);
                throw;
              }
            }
            catch (Exception e)
            {
              exceptionManager_.RecordError(logger_,
                                            e,
                                            "Error during Task Pre-Processing");
            }

            if (!prefetchDisabled && prefetchAttempts >= pollsterOptions_.MaxPrefetchAttempts)
            {
              // No more prefetch attempt: stop going through the messages.
              // The remaining ones are released (by `messagesDispose`) so that other agents can process them
              // while this agent waits for its running task to finish.
              break;
            }
          }
        }
        catch (RpcException e) when (TaskHandler.IsStatusFatal(e.StatusCode))
        {
          // This exception should stop pollster
          healthCheckFailedResult_ = HealthCheckResult.Unhealthy("Worker unavailable",
                                                                 e);

          exceptionManager_.FatalError(logger_,
                                       e,
                                       "Worker unavailable");
          break;
        }
        catch (OperationCanceledException) when (exceptionManager_.EarlyCancellationToken.IsCancellationRequested)
        {
          // The pollster is stopping: a pull or a processing step cancelled by the early token is not an error
          break;
        }
        catch (Exception e)
        {
          exceptionManager_.RecordError(logger_,
                                        e,
                                        "Error while processing the messages from the queue");
        }
      }
    }
    catch (Exception e)
    {
      healthCheckFailedResult_ = HealthCheckResult.Unhealthy("Error in pollster",
                                                             e);

      exceptionManager_.FatalError(logger_,
                                   e,
                                   "Error in pollster: Stop the application");
    }
    finally
    {
      exceptionManager_.UnregisterAndStop(logger_,
                                          "End of Pollster main loop: Stop the application");
      runningTaskQueue_.CloseWriter();
      endLoopReached_ = true;
    }
  }
}
