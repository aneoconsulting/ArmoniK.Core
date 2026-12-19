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
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using ArmoniK.Api.Common.Options;
using ArmoniK.Core.Adapters.Memory;
using ArmoniK.Core.Adapters.MongoDB;
using ArmoniK.Core.Base;
using ArmoniK.Core.Common.gRPC.Services;
using ArmoniK.Core.Common.Injection;
using ArmoniK.Core.Common.Injection.Options;
using ArmoniK.Core.Common.Injection.Options.Database;
using ArmoniK.Core.Common.Meter;
using ArmoniK.Core.Common.Pollster;
using ArmoniK.Core.Common.Pollster.TaskProcessingChecker;
using ArmoniK.Core.Common.Storage;
using ArmoniK.Core.Common.Stream.Worker;
using ArmoniK.Core.Common.Utils;
using ArmoniK.Core.Utils;

using JetBrains.Annotations;

using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

using MongoDB.Bson;
using MongoDB.Driver;

using NUnit.Framework;

using TaskStatus = ArmoniK.Core.Common.Storage.TaskStatus;

namespace ArmoniK.Core.Common.Tests.Helpers;

[MustDisposeResource]
public class TestPollsterProvider : IDisposable
{
  private static readonly ActivitySource    ActivitySource = new("ArmoniK.Core.Common.Tests.TestPollsterProvider");
  private readonly        WebApplication    app_;
  private readonly        MongoTestDatabase database_;

  [SuppressMessage("Usage",
                   "CA2213: Disposable fields must be disposed")]
  public readonly ExceptionManager ExceptionManager;

  private readonly TimeSpan? graceDelay_;

  public readonly  HealthCheckRecord        HealthCheckRecord;
  public readonly  IHostApplicationLifetime Lifetime;
  private readonly IObjectStorage           objectStorage_;
  public readonly  IPartitionTable          PartitionTable;
  public readonly  Common.Pollster.Pollster Pollster;
  public readonly  IResultTable             ResultTable;
  public readonly  ISessionTable            SessionTable;
  public readonly  ISubmitter               Submitter;
  public readonly  ITaskTable               TaskTable;


  public TestPollsterProvider(IWorkerStreamHandler         workerStreamHandler,
                              IAgentHandler                agentHandler,
                              IPullQueueStorage            pullQueueStorage,
                              TimeSpan?                    graceDelay       = null,
                              TimeSpan?                    acquireTimeout   = null,
                              int                          maxError         = 5,
                              IDictionary<string, string>? additionalConfig = null)
  {
    graceDelay_ = graceDelay;
    database_   = MongoTestDatabase.Create();
    var client = database_.CreateClient();

    // Minimal set of configurations to operate on a toy DB
    Dictionary<string, string?> minimalConfig = new()
                                                {
                                                  {
                                                    "Components:TableStorage", "ArmoniK.Adapters.MongoDB.TableStorage"
                                                  },
                                                  {
                                                    "Components:ObjectStorage", "ArmoniK.Adapters.MongoDB.ObjectStorage"
                                                  },
                                                  {
                                                    $"{Adapters.MongoDB.Options.MongoDB.SettingSection}:{nameof(Adapters.MongoDB.Options.MongoDB.DatabaseName)}",
                                                    database_.Name
                                                  },
                                                  {
                                                    $"{Adapters.MongoDB.Options.MongoDB.SettingSection}:{nameof(Adapters.MongoDB.Options.MongoDB.TableStorage)}:{nameof(Adapters.MongoDB.Options.MongoDB.TableStorage.PollingDelayMin)}",
                                                    "00:00:10"
                                                  },
                                                  {
                                                    $"{ComputePlane.SettingSection}:{nameof(ComputePlane.MessageBatchSize)}", "1"
                                                  },
                                                  {
                                                    $"{Injection.Options.Submitter.SettingSection}:{nameof(Injection.Options.Submitter.DefaultPartition)}",
                                                    "DefaultPartition"
                                                  },
                                                  {
                                                    $"{Injection.Options.Pollster.SettingSection}:{nameof(Injection.Options.Pollster.GraceDelay)}", graceDelay is null
                                                                                                                                                      ? TimeSpan
                                                                                                                                                        .FromSeconds(2)
                                                                                                                                                        .ToString()
                                                                                                                                                      : graceDelay
                                                                                                                                                        .ToString()
                                                  },
                                                  {
                                                    $"{Injection.Options.Pollster.SettingSection}:{nameof(Injection.Options.Pollster.PartitionId)}", "DefaultPartition"
                                                  },
                                                  {
                                                    $"{Injection.Options.Pollster.SettingSection}:{nameof(Injection.Options.Pollster.TimeoutBeforeNextAcquisition)}",
                                                    acquireTimeout is null
                                                      ? TimeSpan.FromSeconds(10)
                                                                .ToString()
                                                      : acquireTimeout.ToString()
                                                  },
                                                  {
                                                    $"{Injection.Options.Pollster.SettingSection}:{nameof(Injection.Options.Pollster.MaxErrorAllowed)}",
                                                    maxError.ToString()
                                                  },
                                                  {
                                                    $"{Injection.Options.Pollster.SettingSection}:{nameof(Injection.Options.Pollster.SharedCacheFolder)}",
                                                    Path.Combine(Path.GetTempPath(),
                                                                 "data")
                                                  },
                                                  {
                                                    $"{Injection.Options.Pollster.SettingSection}:{nameof(Injection.Options.Pollster.InternalCacheFolder)}",
                                                    Path.Combine(Path.GetTempPath(),
                                                                 "internal")
                                                  },
                                                };

    if (additionalConfig is not null)
    {
      foreach (var pair in additionalConfig)
      {
        minimalConfig[pair.Key] = pair.Value;
      }
    }

    Console.WriteLine(minimalConfig.ToJson());

    var builder = WebApplication.CreateBuilder();

    builder.WebHost.UseUrls("http://127.0.0.1:0");

    builder.Configuration.AddInMemoryCollection(minimalConfig);

    builder.Logging.ClearProviders();
    builder.Logging.AddProvider(new ConsoleForwardingLoggerProvider());

    builder.Services.AddMongoStorages(builder.Configuration,
                                      NullLogger.Instance)
           .AddSingleton(ActivitySource)
           .AddSingleton<IMongoClient>(client)
           .AddLogging()
           .AddSingleton<ISubmitter, gRPC.Services.Submitter>()
           .AddInitializedOption<Injection.Options.Submitter>(builder.Configuration,
                                                              Injection.Options.Submitter.SettingSection)
           .AddSingleton<IPushQueueStorage, QueueStorage>()
           .AddSingleton("ownerpodid")
           .AddSingleton<DataPrefetcher>()
           .AddHostedService<RunningTaskProcessor>()
           .AddHostedService<PostProcessor>()
           .AddSingleton<RunningTaskQueue>()
           .AddSingleton<PostProcessingTaskQueue>()
           .AddQueueMessageReleaser()
           .AddSingleton<Common.Pollster.Pollster>()
           .AddSingleton<IObjectStorage, ObjectStorage>()
           .AddSingleton<ITaskProcessingChecker, HelperTaskProcessingChecker>()
           .AddInitializedOption<Injection.Options.Pollster>(builder.Configuration,
                                                             Injection.Options.Pollster.SettingSection)
           .AddInitializedOption<InitServices>(builder.Configuration,
                                               InitServices.SettingSection)
           .AddSingleton<InitDatabase>()
           .AddExceptionManager(sp => ExceptionManager.Options.FromPollsterOptions(sp.GetRequiredService<Injection.Options.Pollster>()))
           .AddSingleton<MeterHolder>()
           .AddSingleton<DataCacheMetrics>()
           .AddSingleton<AgentIdentifier>()
           .AddScoped(typeof(FunctionExecutionMetrics<>))
           .AddSingleton<HealthCheckRecord>()
           .AddSingleton(workerStreamHandler)
           .AddSingleton(agentHandler)
           .AddSingleton(pullQueueStorage);

    var computePlanOptions = builder.Configuration.GetRequiredValue<ComputePlane>(ComputePlane.SettingSection);
    builder.Services.AddSingleton(computePlanOptions);

    app_ = builder.Build();
    app_.Start();

    ResultTable       = app_.Services.GetRequiredService<IResultTable>();
    TaskTable         = app_.Services.GetRequiredService<ITaskTable>();
    PartitionTable    = app_.Services.GetRequiredService<IPartitionTable>();
    SessionTable      = app_.Services.GetRequiredService<ISessionTable>();
    Submitter         = app_.Services.GetRequiredService<ISubmitter>();
    Pollster          = app_.Services.GetRequiredService<Common.Pollster.Pollster>();
    objectStorage_    = app_.Services.GetRequiredService<IObjectStorage>();
    ExceptionManager  = app_.Services.GetRequiredService<ExceptionManager>();
    HealthCheckRecord = app_.Services.GetRequiredService<HealthCheckRecord>();
    Lifetime          = app_.Lifetime;

    ResultTable.Init(CancellationToken.None)
               .Wait();
    TaskTable.Init(CancellationToken.None)
             .Wait();
    objectStorage_.Init(CancellationToken.None)
                  .Wait();
    PartitionTable.Init(CancellationToken.None)
                  .Wait();
    SessionTable.Init(CancellationToken.None)
                .Wait();
  }

  public void Dispose()
  {
    app_.StopAsync()
        .Wait();
    ((IDisposable)app_)?.Dispose();
    database_.Dispose();
    GC.SuppressFinalize(this);
  }

  /// <summary>
  ///   Stop the application once <paramref name="trigger" /> completes.
  /// </summary>
  /// <remarks>
  ///   Pollster.MainLoop runs until the application stops, so a test has to stop it before it can assert
  ///   anything. Waiting a fixed delay first makes that a race: MainLoop's finally calls
  ///   ExceptionManager.UnregisterAndStop, so a pollster that ends on its own cancels the early token,
  ///   and a delay awaiting that token then faults instead of firing. Trigger off the event the test is
  ///   actually waiting for and neither problem exists - the trigger is deliberately not cancellable, so
  ///   a pollster that ends first cannot fault this task either.
  ///   <para>
  ///     Task.Run so an already-completed trigger behaves like any other: awaited directly it would not
  ///     yield, and StopApplication would run on the caller's thread before this method returned, stopping
  ///     the application before the test had even started MainLoop.
  ///   </para>
  /// </remarks>
  /// <param name="trigger">Task whose completion means the test has seen what it was waiting for</param>
  public Task StopApplicationWhen(Task trigger)
    => Task.Run(async () =>
                {
                  await trigger.ConfigureAwait(false);

                  Lifetime.StopApplication();
                });

  /// <summary>
  ///   Wait until <paramref name="taskId" /> reaches one of <paramref name="statuses" />.
  /// </summary>
  /// <remarks>
  ///   For what a test asserts about the database there is no event to hook: MainLoop's finally closes
  ///   the running-task queue without awaiting the post processor, so the loop can return before a final
  ///   status is written. Polling the status the test is going to assert on is the closest thing to an
  ///   event - it returns as soon as the work is done, and on timeout it says which status was reached
  ///   instead of surfacing as a puzzling cancellation somewhere else.
  /// </remarks>
  public async Task WaitForTaskStatus(string                  taskId,
                                      ICollection<TaskStatus> statuses,
                                      TimeSpan?               timeout = null)
  {
    var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(30));
    var status   = TaskStatus.Unspecified;

    while (DateTime.UtcNow < deadline)
    {
      status = await TaskTable.GetTaskStatus(taskId,
                                             CancellationToken.None)
                              .ConfigureAwait(false);

      if (statuses.Contains(status))
      {
        return;
      }

      await Task.Delay(TimeSpan.FromMilliseconds(20),
                       CancellationToken.None)
                .ConfigureAwait(false);
    }

    Assert.Fail($"Task '{taskId}' was still {status} after waiting for one of {string.Join(", ", statuses)}");
  }

  /// <summary>
  ///   Wait until the pollster is no longer processing any task.
  /// </summary>
  /// <remarks>
  ///   Draining a task out of Pollster.TaskProcessing is not instantaneous, and it is not something the
  ///   loop ending guarantees, so tests that assert on it wait for it rather than for a delay assumed to
  ///   be longer than the drain takes.
  /// </remarks>
  public async Task WaitForNoTaskProcessing(TimeSpan? timeout = null)
  {
    var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(30));

    while (DateTime.UtcNow < deadline)
    {
      if (Pollster.TaskProcessing.Count == 0)
      {
        return;
      }

      await Task.Delay(TimeSpan.FromMilliseconds(20),
                       CancellationToken.None)
                .ConfigureAwait(false);
    }

    Assert.Fail($"Pollster was still processing {string.Join(", ", Pollster.TaskProcessing.Keys)}");
  }

  /// <summary>
  ///   Wait until the <see cref="RunningTaskProcessor" /> has stopped.
  /// </summary>
  /// <remarks>
  ///   An error raised while executing a task is recorded in the processor's catch block, after the task
  ///   handler has been disposed and has therefore left Pollster.TaskProcessing. Tests that count errors
  ///   have to wait for the processor itself: once it has stopped, every error it saw has been recorded.
  ///   The processor only stops once the early cancellation token is cancelled, so the application has to
  ///   be stopping for this method to return.
  /// </remarks>
  public Task WaitForRunningTaskProcessorEnd()
    => app_.Services.GetServices<IHostedService>()
           .OfType<RunningTaskProcessor>()
           .Single()
           .ExecuteTask ?? Task.CompletedTask;

  public void AssertFailAfterError(int nbError = 1)
  {
    for (var i = 0; i < nbError; i++)
    {
      if (ExceptionManager.Failed)
      {
        Assert.Fail($"ExceptionManager failed after {i} errors while it was expected to failed after {nbError}");
      }

      ExceptionManager.RecordError(null,
                                   null,
                                   "Dummy Error");
    }

    if (!ExceptionManager.Failed)
    {
      Assert.Fail($"ExceptionManager did not failed while it was expected to failed after {nbError}");
    }
  }
}
