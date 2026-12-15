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
using System.Threading.Tasks;

using ArmoniK.Core.Base.DataStructures;
using ArmoniK.Core.Common.Exceptions;
using ArmoniK.Core.Common.Storage;

using Microsoft.Extensions.DependencyInjection;

using NUnit.Framework;

using TaskStatus = ArmoniK.Core.Common.Storage.TaskStatus;

namespace ArmoniK.Core.Adapters.Memory.Tests;

/// <summary>
///   Checks that the in-memory tables do not share state with their callers, that invalid batches leave them unchanged,
///   and that listings report faulty sort keys
/// </summary>
[TestFixture]
public class TableIsolationTests
{
  [SetUp]
  public void SetUp()
  {
    var services = new ServiceCollection();
    services.AddMemoryTables();
    services.AddLogging();

    provider_     = services.BuildServiceProvider(true);
    taskTable_    = provider_.GetRequiredService<ITaskTable>();
    resultTable_  = provider_.GetRequiredService<IResultTable>();
    sessionTable_ = provider_.GetRequiredService<ISessionTable>();
  }

  [TearDown]
  public void TearDown()
    => provider_?.Dispose();

  private ServiceProvider? provider_;
  private ITaskTable?      taskTable_;
  private IResultTable?    resultTable_;
  private ISessionTable?   sessionTable_;

  private static TaskOptions CreateOptions()
    => new(new Dictionary<string, string>
           {
             ["key"] = "value",
           },
           TimeSpan.FromHours(1),
           1,
           1,
           "Partition",
           "Application",
           "Version",
           "Namespace",
           "Service",
           "Engine");

  private static TaskData CreateTask(string taskId)
    => new("SessionId",
           taskId,
           "",
           "",
           $"{taskId}-payload",
           "CreatedBy",
           new List<string>
           {
             "parent",
           },
           new List<string>
           {
             "dependency",
           },
           new List<string>
           {
             "output",
           },
           new List<string>(),
           TaskStatus.Submitted,
           CreateOptions(),
           new Output(OutputStatus.Success,
                      ""));

  private static Result CreateResult(string resultId)
    => new("SessionId",
           resultId,
           "",
           "CreatedBy",
           "",
           "OwnerTaskId",
           ResultStatus.Created,
           new List<string>
           {
             "dependent",
           },
           DateTime.UtcNow,
           null,
           0,
           [],
           false);

  private static void Mutate(TaskData task)
  {
    task.ParentTaskIds.Add("mutated");
    task.DataDependencies.Add("mutated");
    task.ExpectedOutputIds.Add("mutated");
    task.Options.Options["key"] = "mutated";
  }

  private static void AssertUnchanged(TaskData task)
  {
    Assert.That(task.ParentTaskIds,
                Is.EqualTo(new[]
                           {
                             "parent",
                           }));
    Assert.That(task.DataDependencies,
                Is.EqualTo(new[]
                           {
                             "dependency",
                           }));
    Assert.That(task.ExpectedOutputIds,
                Is.EqualTo(new[]
                           {
                             "output",
                           }));
    Assert.That(task.Options.Options["key"],
                Is.EqualTo("value"));
  }

  [Test]
  public async Task CreatedTaskShouldNotShareStateWithTheCaller()
  {
    var task = CreateTask("task");
    await taskTable_!.CreateTasks([task]);

    Mutate(task);

    AssertUnchanged(await taskTable_.ReadTaskAsync("task",
                                                   t => t));
  }

  [Test]
  public async Task ReadTaskShouldNotShareStateWithTheTable()
  {
    await taskTable_!.CreateTasks([CreateTask("task")]);

    Mutate(await taskTable_.ReadTaskAsync("task",
                                          t => t));

    AssertUnchanged(await taskTable_.ReadTaskAsync("task",
                                                   t => t));
  }

  [Test]
  public async Task ReadResultShouldNotShareStateWithTheTable()
  {
    await resultTable_!.Create([CreateResult("result")]);

    (await resultTable_.GetResult("result")).DependentTasks.Add("mutated");

    Assert.That((await resultTable_.GetResult("result")).DependentTasks,
                Is.EqualTo(new[]
                           {
                             "dependent",
                           }));
  }

  [Test]
  public async Task SessionShouldNotShareStateWithTheCallerOrTheTable()
  {
    var partitions = new List<string>
                     {
                       "Partition",
                     };
    var options = CreateOptions();
    var sessionId = await sessionTable_!.SetSessionDataAsync(partitions,
                                                             options,
                                                             null,
                                                             []);
    partitions.Add("mutated");
    options.Options["key"] = "mutated";

    var read = await sessionTable_.GetSessionAsync(sessionId);
    read.PartitionIds.Add("mutated");
    read.Options.Options["other"] = "mutated";

    read = await sessionTable_.GetSessionAsync(sessionId);
    Assert.That(read.PartitionIds,
                Is.EqualTo(new[]
                           {
                             "Partition",
                           }));
    Assert.That(read.Options.Options,
                Is.EqualTo(new Dictionary<string, string>
                           {
                             ["key"] = "value",
                           }));
  }

  [Test]
  public async Task FailedUpdateManyShouldNotUpdateAnyTask()
  {
    await taskTable_!.CreateTasks(Enumerable.Range(0,
                                                   3)
                                            .Select(i => CreateTask($"task{i}")));

    // Setting a null dependency dictionary cannot be applied to the stored tasks
    Assert.That(() => taskTable_.UpdateManyTasks(_ => true,
                                                 new UpdateDefinition<TaskData>().Set(t => t.Status,
                                                                                      TaskStatus.Completed)
                                                                                 .Set(t => t.RemainingDataDependencies,
                                                                                      null!)),
                Throws.Exception);

    var statuses = await taskTable_.FindTasksAsync(_ => true,
                                                   t => t.Status)
                                   .ToListAsync();
    Assert.That(statuses,
                Is.All.EqualTo(TaskStatus.Submitted));
  }

  [Test]
  public async Task DuplicateInACreateTasksBatchShouldLeaveTheTableUnchanged()
  {
    Assert.That(() => taskTable_!.CreateTasks([CreateTask("task0"), CreateTask("task1"), CreateTask("task0")]),
                Throws.Exception);

    Assert.That(await taskTable_!.FindTasksAsync(_ => true,
                                                 t => t.TaskId)
                                 .ToListAsync(),
                Is.Empty);
  }

  [Test]
  public async Task MissingResultInSetTaskOwnershipShouldLeaveTheTableUnchanged()
  {
    await resultTable_!.Create([CreateResult("result")]);

    Assert.That(() => resultTable_.SetTaskOwnership([("result", "newOwner"), ("missing", "newOwner")]),
                Throws.InstanceOf<ResultNotFoundException>());

    Assert.That((await resultTable_.GetResult("result")).OwnerTaskId,
                Is.EqualTo("OwnerTaskId"));
  }

  [Test]
  public async Task MissingResultInAddTaskDependenciesShouldLeaveTheTableUnchanged()
  {
    await resultTable_!.Create([CreateResult("result")]);

    Assert.That(() => resultTable_.AddTaskDependencies(new Dictionary<string, ICollection<string>>
                                                       {
                                                         ["result"]  = ["task"],
                                                         ["missing"] = ["task"],
                                                       }),
                Throws.InstanceOf<ResultNotFoundException>());

    Assert.That((await resultTable_.GetResult("result")).DependentTasks,
                Is.EqualTo(new[]
                           {
                             "dependent",
                           }));
  }

  [Test]
  public async Task FaultySortKeyShouldThrow()
  {
    await taskTable_!.CreateTasks([CreateTask("task0"), CreateTask("task1")]);

    Assert.That(() => taskTable_.ListTasksAsync(_ => true,
                                                t => ((string?)null)!.Length,
                                                t => t.TaskId,
                                                true,
                                                0,
                                                10),
                Throws.InstanceOf<NullReferenceException>());
  }

  [Test]
  public async Task MissingGenericOptionShouldSortAsNull()
  {
    var withOption = CreateTask("withOption");
    var without    = CreateTask("without");
    without.Options.Options.Clear();
    await taskTable_!.CreateTasks([withOption, without]);

    var (tasks, _) = await taskTable_.ListTasksAsync(_ => true,
                                                     t => t.Options.Options["key"],
                                                     t => t.TaskId,
                                                     true,
                                                     0,
                                                     10);

    Assert.That(tasks,
                Is.EqualTo(new[]
                           {
                             "without",
                             "withOption",
                           }));
  }
}
